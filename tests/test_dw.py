"""Testes do estágio dw: ranking em SQL, empate pelo valor exibido e dados sujos."""

from __future__ import annotations

import ast
import csv
import logging
from pathlib import Path

import pandas as pd
import pytest

from mercadofacil import cli
from mercadofacil.estagios import dw

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"
FONTE = Path(dw.__file__)
CABECALHO = ["category", "revenue", "rank"]


def _gravar(caminho: Path, linhas: list[list[str]], bom: bool = False) -> Path:
    texto = "\n".join(",".join(linha) for linha in linhas) + "\n"
    caminho.write_text(("﻿" if bom else "") + texto, encoding="utf-8")
    return caminho


def _rodar(origem: Path, destino: Path) -> list[list[str]]:
    assert cli.main(["dw", "--input", str(origem), "--output", str(destino)]) == 0
    with destino.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


def _receita_da_amostra() -> list[list[str]]:
    """revenue_by_category.csv da amostra, calculado à parte com pandas."""
    eventos = pd.read_parquet(AMOSTRA / "events.parquet")
    produtos = pd.read_parquet(AMOSTRA / "products.parquet")
    compras = eventos[eventos["event_type"] == "purchase"].merge(produtos, on="product_id")
    soma = compras.groupby("category")["price_x"].sum().sort_index()
    return [["category", "revenue"]] + [[c, f"{v:.2f}"] for c, v in soma.items()]


def _oraculo(receitas: list[list[str]]) -> list[list[str]]:
    """Ranking escrito à parte: centavos do valor exibido, desc; category asc."""
    tabela = pd.DataFrame(receitas[1:], columns=receitas[0])
    tabela["exibido"] = tabela["revenue"].map(lambda v: f"{float(v):.2f}")
    tabela["centavos"] = tabela["exibido"].map(lambda v: round(float(v) * 100))
    tabela = tabela.sort_values(["centavos", "category"], ascending=[False, True]).head(5)
    return [CABECALHO] + [
        [c, e, str(i)] for i, (c, e) in enumerate(zip(tabela["category"], tabela["exibido"]), 1)
    ]


# ------------------------------------------------------------------ contrato
@pytest.mark.parametrize("entrada", ["arquivo", "diretorio"])
def test_amostra_contra_oraculo(entrada: str, tmp_path: Path) -> None:
    receitas = _receita_da_amostra()
    origem = _gravar(tmp_path / "revenue_by_category.csv", receitas)
    resultado = _rodar(origem if entrada == "arquivo" else tmp_path, tmp_path / "top.csv")
    assert resultado == _oraculo(receitas)
    assert [linha[0] for linha in resultado[1:]] == ["livros", "eletronicos", "moda"]


def test_empates_corte_e_valor_exibido(tmp_path: Path) -> None:
    """Um só Spark para os casos de ordenação."""
    receitas = [
        ["category", "revenue"],
        ["zeta", "10.305"],   # exibido 10.30: empata com alfa e beta
        ["beta", "10.30"],
        ["alfa", "10.3"],     # "10.3" e "10.30" são a mesma receita
        ["grande", "9.50"],   # texto: "9.50" > "10.30"; número: menor
        ["outra", "9.50"],    # 5ª e 6ª empatadas: entra "grande"
        ["xis", "100.00"],
    ]
    origem = _gravar(tmp_path / "revenue_by_category.csv", receitas)
    resultado = _rodar(origem, tmp_path / "top.csv")
    assert resultado == [
        CABECALHO,
        ["xis", "100.00", "1"],
        ["alfa", "10.30", "2"],
        ["beta", "10.30", "3"],
        ["zeta", "10.30", "4"],
        ["grande", "9.50", "5"],
    ]
    assert resultado == _oraculo(receitas)


def test_ranking_e_sql_com_row_number_sem_arredondar() -> None:
    consulta = dw.CONSULTA_TOP_CATEGORIAS.upper()
    assert "ROW_NUMBER() OVER (ORDER BY CENTAVOS DESC, CATEGORY ASC)" in " ".join(consulta.split())
    for proibido in ("ROUND(", "CAST(", "DECIMAL", "RANK()", "DENSE_RANK"):
        assert proibido not in consulta, proibido
    arvore = ast.parse(FONTE.read_text(encoding="utf-8"))
    chamadas = {n.func.attr for n in ast.walk(arvore)
                if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)}
    assert "sql" in chamadas, "o ranking roda em spark.sql"
    for proibido in ("orderBy", "sort", "limit", "groupBy"):
        assert proibido not in chamadas, proibido


# ------------------------------------------------------------------ carga (sem Spark)
def test_carga_com_dados_sujos() -> None:
    linhas = [
        ["category", "revenue"],
        ["moda", "10.00"],
        ["moda", "5.25"],          # soma parcial: 15.25
        ["", "3.00"],              # sem categoria
        ["  ", "3.00"],
        ["livros", ""],            # receita vazia
        ["casa", "abc"],
        ["esporte", "1_000"],
        ["eletronicos", "0.00"],   # receita conhecida zero: entra
        ["frio", "-2.50"],         # negativa: entra como está
        ["quase", "-0.001"],       # exibido -0.00 vira 0.00
        ["a", "1", "extra"],       # colunas a mais
        [],                        # linha em branco
    ]
    contadores = dw.Contadores()
    receitas = dw.carregar(linhas, contadores)
    assert receitas == [
        dw.Receita("moda", "15.25", 1525),
        dw.Receita("eletronicos", "0.00", 0),
        dw.Receita("frio", "-2.50", -250),
        dw.Receita("quase", "0.00", 0),
    ]
    assert (contadores.sem_categoria, contadores.receita_invalida,
            contadores.linhas_malformadas) == (2, 3, 1)
    assert contadores.repetidas == {"moda": 2}


@pytest.mark.parametrize("cabecalho", [["category", "receita"], ["revenue", "category"], []])
def test_cabecalho_errado_falha(cabecalho: list[str], tmp_path: Path) -> None:
    origem = tmp_path / "revenue_by_category.csv"
    origem.write_text(",".join(cabecalho) + "\nmoda,1.00\n" if cabecalho else "", encoding="utf-8")
    assert cli.main(["dw", "--input", str(origem), "--output", str(tmp_path / "s.csv")]) == 1


def test_so_cabecalho_grava_so_cabecalho(tmp_path: Path) -> None:
    origem = _gravar(tmp_path / "revenue_by_category.csv", [["category", "revenue"]])
    assert _rodar(origem, tmp_path / "s.csv") == [CABECALHO]


def test_bom_e_avisos_no_estagio(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    origem = _gravar(tmp_path / "revenue_by_category.csv", [
        ["category", "revenue"], ["moda", "1.00"], ["moda", "2.00"],
        ["casa", "abc"], ["frio", "-1.00"],
    ], bom=True)
    with caplog.at_level(logging.WARNING, logger="mercadofacil.dw"):
        resultado = _rodar(origem, tmp_path / "s.csv")
    assert resultado == [CABECALHO, ["moda", "3.00", "1"], ["frio", "-1.00", "2"]]
    for trecho in ("'moda' aparece 2 vezes: receitas somadas",
                   "1 linhas com revenue vazio ou inválido",
                   "1 categorias com receita negativa"):
        assert trecho in caplog.text, trecho
