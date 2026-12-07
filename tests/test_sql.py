"""Testes do estágio sql: consulta em SQL, join, dados sujos e consistência."""

from __future__ import annotations

import ast
import csv
import logging
import re
from pathlib import Path

import pandas as pd
import pytest

from mercadofacil import cli
from mercadofacil.estagios import sql
from mercadofacil.spark import sessao_spark

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"
FONTE = Path(sql.__file__)


def _ler_csv(caminho: Path) -> list[list[str]]:
    with caminho.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


def _rodar(origem: Path, destino: Path) -> list[list[str]]:
    assert cli.main(["sql", "--input", str(origem), "--output", str(destino)]) == 0
    return _ler_csv(destino)


@pytest.fixture(scope="module")
def saidas_amostra(tmp_path_factory: pytest.TempPathFactory) -> dict[str, list[list[str]]]:
    """Roda sql e rdd uma vez sobre a amostra (cada execução sobe o Spark)."""
    pasta = tmp_path_factory.mktemp("amostra")
    saidas = {}
    for estagio, nome in (("sql", "revenue_by_category.csv"), ("rdd", "revenue_by_user.csv")):
        destino = pasta / nome
        assert cli.main([estagio, "--input", str(AMOSTRA), "--output", str(destino)]) == 0
        saidas[estagio] = _ler_csv(destino)
    return saidas


def test_codigo_agrega_em_sql_e_nao_na_api_de_dataframe() -> None:
    codigo = FONTE.read_text(encoding="utf-8")
    consulta = sql.CONSULTA_RECEITA_POR_CATEGORIA.upper()
    for exigido in ("JOIN", "WHERE E.EVENT_TYPE = 'PURCHASE'", "GROUP BY",
                    "SUM(TRY_CAST(E.PRICE AS DOUBLE))", "ORDER BY"):
        assert exigido in consulta, exigido
    assert "ROUND" not in consulta, "o arredondamento é feito uma vez, no Python"
    # Pela árvore sintática: ", ".join(...) sobre texto não é join de DataFrame.
    chamadas = {
        no.func.attr
        for no in ast.walk(ast.parse(codigo))
        if isinstance(no, ast.Call) and isinstance(no.func, ast.Attribute)
        and not (isinstance(no.func.value, ast.Constant) and isinstance(no.func.value.value, str))
    }
    proibidas = {"groupBy", "groupby", "agg", "join", "orderBy", "sort", "sum", "where", "filter"}
    assert not chamadas & proibidas, chamadas & proibidas
    assert {"sql", "createOrReplaceTempView"} <= chamadas


def test_amostra_contra_oraculo(saidas_amostra: dict[str, list[list[str]]]) -> None:
    eventos = pd.read_parquet(AMOSTRA / "events.parquet")
    produtos = pd.read_parquet(AMOSTRA / "products.parquet")
    compras = eventos[eventos["event_type"] == "purchase"].merge(produtos, on="product_id")
    soma = compras.groupby("category")["price_x"].sum().sort_index()
    esperado = [["category", "revenue"]] + [[c, f"{v:.2f}"] for c, v in soma.items()]
    assert saidas_amostra["sql"] == esperado
    assert all(re.fullmatch(r"\d+\.\d{2}", r) for _, r in saidas_amostra["sql"][1:])


def test_consistencia_entre_rdd_e_sql(saidas_amostra: dict[str, list[list[str]]]) -> None:
    # Todo produto comprado está no catálogo: a receita total tem de bater.
    total_sql = sum(float(r) for _, r in saidas_amostra["sql"][1:])
    total_rdd = sum(float(r) for _, r in saidas_amostra["rdd"][1:])
    assert f"{total_sql:.2f}" == f"{total_rdd:.2f}"


def _parquets(pasta: Path, eventos: list[dict], produtos: list[dict]) -> Path:
    pasta.mkdir()
    pd.DataFrame(eventos).astype({"price": "float64"}).to_parquet(pasta / "events.parquet")
    pd.DataFrame(produtos).to_parquet(pasta / "products.parquet")
    return pasta


def test_dados_sujos_duplicata_orfaos_nulos_e_ordem(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    produtos = [
        {"product_id": 1, "category": "moda"},
        {"product_id": 1, "category": "livros"},   # duplicata: fica a primeira
        {"product_id": 2, "category": "Zeta"},
        {"product_id": 3, "category": "ágape"},
        {"product_id": 4, "category": None},
        {"product_id": 5, "category": ""},
        {"product_id": 6, "category": "brinquedos"},
        {"product_id": None, "category": "moda"},  # sem id: não é duplicata
        {"product_id": None, "category": "moda"},
    ]
    def compra(pid: int, preco: float | None) -> dict:
        return {"product_id": pid, "event_type": "purchase", "price": preco}

    eventos = [
        compra(1, 10.0), compra(1, 0.1), compra(1, 0.2),
        compra(2, 5.0), compra(3, 2.5),
        compra(4, 7.0), compra(5, 8.0),            # sem categoria
        compra(6, None),                           # categoria só sem preço
        compra(2, None),                           # não soma, Zeta continua
        compra(99, 50.0),                          # produto fora do catálogo
        {"product_id": 2, "event_type": "view", "price": 1000.0},
    ]
    origem = _parquets(tmp_path / "bruto", eventos, produtos)
    with caplog.at_level(logging.INFO, logger="mercadofacil.sql"):
        resultado = _rodar(origem, tmp_path / "saida.csv")

    # Ordem de code point, a mesma do sorted() do Python: Z < b < m < á.
    # brinquedos só tem compra sem preço: entra com a receita conhecida, 0.00.
    assert resultado == [
        ["category", "revenue"], ["Zeta", "5.00"], ["brinquedos", "0.00"],
        ["moda", "10.30"], ["ágape", "2.50"],
    ]
    assert [linha[0] for linha in resultado[1:]] == sorted(linha[0] for linha in resultado[1:])
    for trecho in (
        "1 linhas de product_id duplicado", "2 produtos sem product_id",
        "1 compras de produto fora do catálogo",
        "2 compras de produto sem categoria", "2 compras sem price",
        "1 categorias só com compras sem preço (receita conhecida 0.00)",
        "estratégia de join: BroadcastHashJoin",
    ):
        assert trecho in caplog.text, trecho


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_price_em_texto_vira_null_com_ou_sem_ansi(ansi: str, tmp_path: Path) -> None:
    # Parquet com price em texto: sem o TRY_CAST, o ANSI ligado daria erro.
    pasta = tmp_path / "bruto"
    pasta.mkdir()
    pd.DataFrame([
        {"product_id": 1, "event_type": "purchase", "price": "10.5"},
        {"product_id": 1, "event_type": "purchase", "price": "abc"},
        {"product_id": 1, "event_type": "purchase", "price": None},
    ]).to_parquet(pasta / "events.parquet")
    pd.DataFrame([{"product_id": 1, "category": "moda"}]).to_parquet(pasta / "products.parquet")
    with sessao_spark("teste-ansi") as spark:
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        sql.registrar_views(spark, pasta)
        assert sql.receita_por_categoria(spark) == [("moda", 10.5)]
        diagnostico = sql.diagnosticar(spark)
    assert diagnostico["precos_invalidos"] == 1 and diagnostico["compras_sem_preco"] == 1


def test_sem_compras_grava_so_cabecalho(tmp_path: Path) -> None:
    origem = _parquets(
        tmp_path / "bruto",
        [{"product_id": 1, "event_type": "view", "price": 1.0}],
        [{"product_id": 1, "category": "moda"}],
    )
    assert _rodar(origem, tmp_path / "s.csv") == [["category", "revenue"]]


@pytest.mark.parametrize("caso", ["arquivo", "sem_products", "sem_coluna"])
def test_entrada_invalida_retorna_1_sem_saida(caso: str, tmp_path: Path) -> None:
    if caso == "arquivo":
        origem = AMOSTRA / "events.parquet"
    elif caso == "sem_products":
        origem = tmp_path / "bruto"
        origem.mkdir()
        (origem / "events.parquet").write_bytes((AMOSTRA / "events.parquet").read_bytes())
    else:
        origem = _parquets(
            tmp_path / "bruto",
            [{"product_id": 1, "event_type": "purchase", "price": 1.0}],
            [{"product_id": 1, "categoria": "moda"}],   # coluna com nome errado
        )
    destino = tmp_path / "s.csv"
    assert cli.main(["sql", "--input", str(origem), "--output", str(destino)]) == 1
    assert not destino.exists()
