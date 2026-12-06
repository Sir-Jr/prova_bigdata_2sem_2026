"""Testes dos utilitários de saída (formato exigido pelo enunciado)."""

from __future__ import annotations

import json
import math
import re
from decimal import Decimal
from pathlib import Path

import pytest
from hypothesis import given, strategies as st

from mercadofacil.saida import escrever_csv, escrever_json, formatar_2casas


# --------------------------------------------------------------- formatar_2casas
@pytest.mark.parametrize(
    ("valor", "esperado"),
    [
        (0, "0.00"),
        (10, "10.00"),
        (1.5, "1.50"),
        (1234.567, "1234.57"),
        (0.125, "0.12"),     # float binário: 0.125 é exato e arredonda para par
        (2.675, "2.67"),     # 2.675 em float é 2.67499999...; igual ao f"{x:.2f}"
        (Decimal("2.675"), "2.67"),  # Decimal segue a mesma regra do float
    ],
)
def test_formatar_2casas_casos_conhecidos(valor: float, esperado: str) -> None:
    assert formatar_2casas(valor) == esperado


@given(st.floats(allow_nan=False, allow_infinity=False, min_value=-1e12, max_value=1e12))
def test_formatar_2casas_sempre_duas_casas_e_igual_ao_fstring(valor: float) -> None:
    texto = formatar_2casas(valor)
    assert re.fullmatch(r"-?\d+\.\d{2}", texto)
    assert texto == f"{valor:.2f}"


# --------------------------------------------------------------- escrever_csv
def test_escrever_csv_formato(tmp_path: Path) -> None:
    destino = tmp_path / "sub" / "saida.csv"  # diretório pai ainda não existe
    total = escrever_csv(
        destino,
        ["category", "revenue"],
        [("eletrônicos", formatar_2casas(10)), ("casa, jardim", "5.50")],
    )
    assert total == 2
    bruto = destino.read_bytes()
    assert b"\r\n" not in bruto, "quebra de linha deve ser \\n"
    assert bruto.decode("utf-8") == (
        "category,revenue\n"
        "eletrônicos,10.00\n"
        '"casa, jardim",5.50\n'
    )


def test_escrever_csv_sem_linhas_grava_so_cabecalho(tmp_path: Path) -> None:
    destino = tmp_path / "vazio.csv"
    assert escrever_csv(destino, ["word", "count"], []) == 0
    assert destino.read_text(encoding="utf-8") == "word,count\n"


def test_escrever_csv_rejeita_linha_com_colunas_erradas(tmp_path: Path) -> None:
    destino = tmp_path / "erro.csv"
    with pytest.raises(ValueError):
        escrever_csv(destino, ["a", "b"], [(1, 2), (3,)])
    # Gravação atômica: nada fica no diretório em caso de falha.
    assert list(tmp_path.iterdir()) == []


def test_escrever_csv_sobrescreve_arquivo_existente(tmp_path: Path) -> None:
    destino = tmp_path / "saida.csv"
    destino.write_text("antigo\n", encoding="utf-8")
    escrever_csv(destino, ["x"], [(1,)])
    assert destino.read_text(encoding="utf-8") == "x\n1\n"


def test_saida_legivel_por_outros_usuarios(tmp_path: Path) -> None:
    # Regressão: mkstemp cria com 0600 e a correção pode ler com outro usuário.
    csv_ = tmp_path / "a.csv"
    json_ = tmp_path / "b.json"
    escrever_csv(csv_, ["x"], [(1,)])
    escrever_json(json_, {"x": 1})
    for arquivo in (csv_, json_):
        assert arquivo.stat().st_mode & 0o777 == 0o644


# --------------------------------------------------------------- escrever_json
def test_escrever_json_chaves_ordenadas_e_utf8(tmp_path: Path) -> None:
    destino = tmp_path / "resumo.json"
    escrever_json(destino, {"b": 1, "a": {"z": "ação", "c": [1, 2]}})
    texto = destino.read_text(encoding="utf-8")
    assert "ação" in texto, "não deve escapar acentos"
    assert texto.index('"a"') < texto.index('"b"')
    assert texto.index('"c"') < texto.index('"z"')
    assert texto.endswith("\n")
    assert json.loads(texto) == {"a": {"c": [1, 2], "z": "ação"}, "b": 1}


def test_escrever_json_recusa_nan(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        escrever_json(tmp_path / "x.json", {"accuracy": math.nan})
    assert list(tmp_path.iterdir()) == []
