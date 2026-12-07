"""Testes do estágio viz: pct_share, arredondamento por linha e casos de borda."""

from __future__ import annotations

import csv
import logging
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path

import pytest

from mercadofacil import cli
from mercadofacil.estagios import viz

CABECALHO = ["category", "revenue", "rank", "pct_share"]


def _gravar(caminho: Path, linhas: list[list[str]], bom: bool = False) -> Path:
    texto = "\n".join(",".join(linha) for linha in linhas) + "\n"
    caminho.write_text(("﻿" if bom else "") + texto, encoding="utf-8")
    return caminho


def _rodar(origem: Path, destino: Path) -> list[list[str]]:
    assert cli.main(["viz", "--input", str(origem), "--output", str(destino)]) == 0
    with destino.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


def _oraculo(linhas: list[list[str]]) -> list[list[str]]:
    """Outro mecanismo: Decimal, com o half-even sobre o valor binário do float."""
    dados = sorted(linhas[1:], key=lambda l: (int(l[2]), l[0]))
    total = sum(Decimal(l[1]) for l in dados)
    def pct(v: str) -> str:
        bruto = Decimal(float(v) / float(total) * 100)  # o valor binário exato
        return str(bruto.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN))
    return [CABECALHO] + [[c, f"{Decimal(r):.2f}", k, pct(r)] for c, r, k in dados]


# ------------------------------------------------------------------ contrato
def test_amostra_do_dw(tmp_path: Path) -> None:
    # top_categories.csv da amostra (saída do dw: livros, eletronicos, moda).
    entrada = [["category", "revenue", "rank"], ["livros", "885.52", "1"],
               ["eletronicos", "679.58", "2"], ["moda", "251.16", "3"]]
    resultado = _rodar(_gravar(tmp_path / "top_categories.csv", entrada), tmp_path / "d.csv")
    assert resultado == _oraculo(entrada)
    assert resultado[1] == ["livros", "885.52", "1", "48.76"]
    # Na amostra, os arredondamentos somam 100.01 (48.76 + 37.42 + 13.83).
    assert sum(Decimal(linha[3]) for linha in resultado[1:]) == Decimal("100.01")


def test_entrada_em_diretorio_e_ordem_por_rank(tmp_path: Path) -> None:
    entrada = [["category", "revenue", "rank"], ["b", "10.00", "2"], ["a", "30.00", "1"]]
    _gravar(tmp_path / "top_categories.csv", entrada)
    assert _rodar(tmp_path, tmp_path / "d.csv") == [
        CABECALHO, ["a", "30.00", "1", "75.00"], ["b", "10.00", "2", "25.00"],
    ]


def test_arredondamento_por_linha_nao_forca_100(tmp_path: Path) -> None:
    entrada = [["category", "revenue", "rank"], ["a", "1.00", "1"],
               ["b", "1.00", "2"], ["c", "1.00", "3"]]
    resultado = _rodar(_gravar(tmp_path / "t.csv", entrada), tmp_path / "d.csv")
    assert [linha[3] for linha in resultado[1:]] == ["33.33", "33.33", "33.33"]
    assert sum(Decimal(linha[3]) for linha in resultado[1:]) == Decimal("99.99")


# ------------------------------------------------------------------ bordas
def test_soma_zero_ou_negativa_da_participacao_zero(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    for receitas in (["0.00", "0.00"], ["5.00", "-7.00"]):
        entrada = [["category", "revenue", "rank"],
                   ["a", receitas[0], "1"], ["b", receitas[1], "2"]]
        with caplog.at_level(logging.WARNING, logger="mercadofacil.viz"):
            resultado = _rodar(_gravar(tmp_path / "t.csv", entrada), tmp_path / "d.csv")
        assert [linha[3] for linha in resultado[1:]] == ["0.00", "0.00"]
        assert "participação indefinida" in caplog.text
        caplog.clear()


def test_negativa_com_soma_positiva_aplica_a_formula(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    entrada = [["category", "revenue", "rank"], ["a", "30.00", "1"], ["b", "-10.00", "2"]]
    with caplog.at_level(logging.WARNING, logger="mercadofacil.viz"):
        resultado = _rodar(_gravar(tmp_path / "t.csv", entrada), tmp_path / "d.csv")
    assert [linha[3] for linha in resultado[1:]] == ["150.00", "-50.00"]
    assert "receita negativa" in caplog.text


def test_dados_sujos_e_bom(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    entrada = [
        ["category", "revenue", "rank"],
        ["a", "30.00", "1"],
        ["a", "30.00", "2"],      # repetida: fica a de menor rank
        ["", "5.00", "3"],
        ["c", "abc", "4"],
        ["d", "10.00", "x"],
        ["e", "10.00", "5", "extra"],
        ["f", "10.00", "6"],
    ]
    with caplog.at_level(logging.WARNING, logger="mercadofacil.viz"):
        resultado = _rodar(_gravar(tmp_path / "t.csv", entrada, bom=True), tmp_path / "d.csv")
    assert resultado == [CABECALHO, ["a", "30.00", "1", "75.00"], ["f", "10.00", "6", "25.00"]]
    for trecho in ("1 linhas com category repetida", "1 linhas com category vazia",
                   "1 linhas com revenue vazio ou inválido", "1 linhas com rank inválido",
                   "1 linhas com número de colunas diferente de 3"):
        assert trecho in caplog.text, trecho


def test_so_cabecalho_e_cabecalho_errado(tmp_path: Path) -> None:
    origem = _gravar(tmp_path / "t.csv", [["category", "revenue", "rank"]])
    assert _rodar(origem, tmp_path / "d.csv") == [CABECALHO]
    errado = _gravar(tmp_path / "e.csv", [["category", "revenue"], ["a", "1.00"]])
    assert cli.main(["viz", "--input", str(errado), "--output", str(tmp_path / "x.csv")]) == 1


def test_codigo_nao_usa_spark() -> None:
    assert "pyspark" not in Path(viz.__file__).read_text(encoding="utf-8")


def test_repetida_fica_a_de_menor_rank_em_qualquer_ordem(tmp_path: Path) -> None:
    """A sobrevivente é a melhor posição, não a primeira linha do arquivo."""
    entrada = [
        ["category", "revenue", "rank"],
        ["a", "10.00", "3"],      # aparece antes, mas é a pior posição
        ["b", "20.00", "2"],
        ["a", "30.00", "1"],      # melhor posição: é esta que fica
    ]
    resultado = _rodar(_gravar(tmp_path / "t.csv", entrada), tmp_path / "d.csv")
    assert resultado[1:] == [["a", "30.00", "1", "60.00"], ["b", "20.00", "2", "40.00"]]
