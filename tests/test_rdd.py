"""Testes do estágio rdd: API de baixo nível, lazy evaluation e dados sujos."""

from __future__ import annotations

import csv
import json
import logging
import re
from pathlib import Path

import pandas as pd
import pytest

from mercadofacil import cli
from mercadofacil.estagios import rdd
from mercadofacil.spark import sessao_spark

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"
EVENTOS = AMOSTRA / "events.jsonl"
FONTE = Path(rdd.__file__)


def _rodar(origem: Path, destino: Path) -> list[list[str]]:
    assert cli.main(["rdd", "--input", str(origem), "--output", str(destino)]) == 0
    with destino.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


def _oraculo() -> list[list[str]]:
    """Conta independente, com pandas (outra ferramenta, mesma regra)."""
    eventos = pd.read_json(EVENTOS, lines=True)
    compras = eventos[eventos["event_type"] == "purchase"]
    soma = compras.groupby("user_id")["price"].sum().sort_index()
    return [["user_id", "revenue"]] + [[str(u), f"{v:.2f}"] for u, v in soma.items()]


# ------------------------------------------------------------------ unidades
@pytest.mark.parametrize(
    ("linha", "esperado"),
    [
        ('{"event_type": "purchase", "user_id": 7, "price": 1.5}', (True, 7, 1.5)),
        ('{"event_type": "purchase", "user_id": "7", "price": "2"}', (True, 7, 2.0)),
        ('{"event_type": "purchase", "user_id": 7, "price": null}', (True, 7, None)),
        ('{"event_type": "purchase", "user_id": 7, "price": "abc"}', (True, 7, None)),
        ('{"event_type": "purchase", "user_id": 7}', (True, 7, None)),
        ('{"event_type": "view", "user_id": "x"}', (False, None, None)),
        ('{"event_type": "Purchase", "user_id": 7, "price": 1}', (False, None, None)),
        ('{"event_type": "purchase", "user_id": "x", "price": 1}', None),
        ('{"event_type": "purchase", "user_id": true, "price": 1}', None),
        ("{quebrado", None),
        ("[1, 2]", None),
        ("   ", None),
    ],
)
def test_interpretar_linha(linha: str, esperado: rdd.Registro | None) -> None:
    assert rdd.interpretar_linha(linha) == esperado


def test_somar_ignorando_nulos_tem_semantica_do_sum() -> None:
    assert rdd.somar_ignorando_nulos(None, None) is None
    assert rdd.somar_ignorando_nulos(None, 2.0) == 2.0
    assert rdd.somar_ignorando_nulos(1.5, None) == 1.5
    assert rdd.somar_ignorando_nulos(1.5, 2.0) == 3.5


def test_codigo_usa_so_a_api_de_baixo_nivel() -> None:
    codigo = FONTE.read_text(encoding="utf-8")
    for proibido in ("spark.read", "createDataFrame", ".toDF(", "spark.sql(", "pyspark.sql"):
        assert proibido not in codigo, proibido
    for exigido in (".map(", ".filter(", ".reduceByKey(", ".sortByKey(", ".collect()"):
        assert exigido in codigo, exigido
    assert ".groupByKey(" not in codigo


# ------------------------------------------------------------------ Spark
def test_lazy_evaluation_so_a_acao_executa() -> None:
    with sessao_spark("teste-lazy") as spark:
        sc = spark.sparkContext
        sc.setJobGroup("lazy", "teste de lazy evaluation")
        rastreador = sc.statusTracker()
        receita = rdd.montar_receita(sc.textFile(str(EVENTOS)))
        assert rastreador.getJobIdsForGroup("lazy") == [], "transformações não executam"
        resultado = receita.collect()
        assert len(rastreador.getJobIdsForGroup("lazy")) == 1, "só a ação executa"
        linhagem = rdd._linhagem(receita)
    assert resultado[0] == (1000, 365.4)
    assert "ShuffledRDD" in linhagem, "reduceByKey faz shuffle"


@pytest.mark.parametrize("entrada", ["arquivo", "diretorio"])
def test_estagio_na_amostra_contra_oraculo(entrada: str, tmp_path: Path) -> None:
    origem = EVENTOS if entrada == "arquivo" else AMOSTRA
    resultado = _rodar(origem, tmp_path / "revenue_by_user.csv")
    assert resultado == _oraculo()
    # Formato lido da saída do estágio (não do oráculo): 2 casas sempre.
    assert all(re.fullmatch(r"\d+\.\d{2}", receita) for _, receita in resultado[1:])


def test_dados_sujos_ordem_numerica_e_arredondamento(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    eventos = [
        {"event_type": "purchase", "user_id": 1000, "price": 10.0},
        {"event_type": "purchase", "user_id": "999", "price": 0.1},   # id texto
        {"event_type": "purchase", "user_id": 999, "price": 0.2},     # 0.1 + 0.2
        {"event_type": "purchase", "user_id": 1000, "price": None},   # não soma
        {"event_type": "purchase", "user_id": 1000, "price": "abc"},  # vira null
        {"event_type": "purchase", "user_id": 5, "price": None},      # só sem preço
        {"event_type": "purchase", "user_id": "x", "price": 3.0},     # sem chave
        {"event_type": "view", "user_id": 42, "price": 99.0},         # não é compra
        {"event_type": "Purchase", "user_id": 42, "price": 99.0},     # caixa diferente
    ]
    origem = tmp_path / "events.jsonl"
    linhas = [json.dumps(e) for e in eventos] + ["{quebrado", ""]
    origem.write_text("\n".join(linhas) + "\n", encoding="utf-8")

    with caplog.at_level(logging.WARNING, logger="mercadofacil.rdd"):
        resultado = _rodar(origem, tmp_path / "saida.csv")

    # 999 antes de 1000: ordem numérica (a de texto inverteria). O usuário 5
    # só tem compra sem preço: entra com a receita conhecida, 0.00.
    assert resultado == [
        ["user_id", "revenue"], ["5", "0.00"], ["999", "0.30"], ["1000", "10.00"],
    ]
    for trecho in (
        "1 linhas inválidas", "1 compras sem user_id", "2 compras sem price",
        "1 compras com price inválido",
        "1 usuários só com compras sem preço aparecem com receita conhecida 0.00",
    ):
        assert trecho in caplog.text, trecho


def test_particionamento_diferente_da_o_mesmo_resultado() -> None:
    # Muda a ordem das somas parciais: 1 partição × redistribuído em 7.
    # Com preços de 2 casas, a formatação absorve a diferença do float.
    import random

    gerador = random.Random(42)
    linhas = [
        json.dumps({"event_type": "purchase", "user_id": gerador.randint(1, 5),
                    "price": round(gerador.uniform(0.01, 500.0), 2)})
        for _ in range(3000)
    ]
    with sessao_spark("teste-particoes") as spark:
        sc = spark.sparkContext
        uma = rdd.montar_receita(sc.parallelize(linhas, 1)).collect()
        sete = rdd.montar_receita(sc.parallelize(linhas, 1).repartition(7)).collect()
    formatar = lambda pares: [(u, f"{v:.2f}") for u, v in pares]  # noqa: E731
    assert [u for u, _ in uma] == [u for u, _ in sete] == [1, 2, 3, 4, 5]
    # O teste só prova algo se a ordem das somas mudou de fato o float bruto.
    assert uma != sete, "os particionamentos deveriam gerar somas brutas diferentes"
    assert formatar(uma) == formatar(sete)


def test_execucoes_repetidas_dao_o_mesmo_arquivo(tmp_path: Path) -> None:
    origem = tmp_path / "events.jsonl"
    origem.write_text('{"event_type": "view", "user_id": 1, "price": 1}\n', encoding="utf-8")
    assert _rodar(origem, tmp_path / "a.csv") == [["user_id", "revenue"]]

    (tmp_path / "b").mkdir()
    _rodar(EVENTOS, tmp_path / "b" / "1.csv")
    _rodar(EVENTOS, tmp_path / "b" / "2.csv")
    assert (tmp_path / "b" / "1.csv").read_bytes() == (tmp_path / "b" / "2.csv").read_bytes()


def test_diretorio_sem_eventos_retorna_1(tmp_path: Path) -> None:
    destino = tmp_path / "x.csv"
    assert cli.main(["rdd", "--input", str(tmp_path), "--output", str(destino)]) == 1
    assert not destino.exists()


