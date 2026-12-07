"""Testes do estágio nlp: tokens, léxico, ordenação e dados sujos."""

from __future__ import annotations

import csv
import json
import logging
import re
from pathlib import Path

import pandas as pd
import pytest

from mercadofacil import cli
from mercadofacil.estagios import nlp

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"
REVIEWS = AMOSTRA / "reviews.jsonl"
FONTE = Path(nlp.__file__)

# Léxico redigitado do README (não importado do estágio): um erro de digitação
# no módulo aparece aqui como divergência.
POSITIVOS_README = set(
    "excelente adorei recomendo otima rapida satisfeito perfeito funcionou "
    "bem gostei muito bastante super qualidade".split(" ")
)
NEGATIVOS_README = set(
    "pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split(" ")
)


def _rodar(origem: Path, destino: Path) -> list[list[str]]:
    assert cli.main(["nlp", "--input", str(origem), "--output", str(destino)]) == 0
    with destino.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


def _oraculo(reviews: pd.DataFrame) -> list[list[str]]:
    """Outro mecanismo: regex para os tokens e pandas ``isin`` para o léxico."""
    tokens = reviews["text"].map(lambda t: re.findall(r"\S+", t))
    explodido = tokens.explode().dropna()
    pos = explodido.isin(POSITIVOS_README).groupby(level=0).sum()
    neg = explodido.isin(NEGATIVOS_README).groupby(level=0).sum()
    tabela = pd.DataFrame({
        "review_id": reviews["review_id"],
        "tokens": tokens.map(len),
        "pos": pos.reindex(reviews.index, fill_value=0),
        "neg": neg.reindex(reviews.index, fill_value=0),
    }).sort_values("review_id")
    tabela["sentiment"] = "neu"
    tabela.loc[tabela["pos"] > tabela["neg"], "sentiment"] = "pos"
    tabela.loc[tabela["neg"] > tabela["pos"], "sentiment"] = "neg"
    return [list(nlp.CABECALHO)] + [
        [r.review_id, str(r.tokens), r.sentiment] for r in tabela.itertuples()
    ]


def _jsonl(caminho: Path, linhas: list[object]) -> Path:
    texto = [x if isinstance(x, str) else json.dumps(x, ensure_ascii=False) for x in linhas]
    caminho.write_text("\n".join(texto) + "\n", encoding="utf-8")
    return caminho


# ------------------------------------------------------------------ contrato
@pytest.mark.parametrize("entrada", ["arquivo", "diretorio"])
def test_amostra_contra_oraculo(entrada: str, tmp_path: Path) -> None:
    origem = REVIEWS if entrada == "arquivo" else AMOSTRA
    resultado = _rodar(origem, tmp_path / "sentiment.csv")
    reviews = pd.read_json(REVIEWS, lines=True, dtype={"review_id": str})
    assert resultado == _oraculo(reviews)
    assert len(resultado) == 16  # cabeçalho + 15 reviews


def test_lexico_do_estagio_e_o_do_readme() -> None:
    assert nlp.POSITIVOS == POSITIVOS_README
    assert nlp.NEGATIVOS == NEGATIVOS_README
    assert not nlp.POSITIVOS & nlp.NEGATIVOS


def test_codigo_nao_usa_spark() -> None:
    codigo = FONTE.read_text(encoding="utf-8")
    assert "pyspark" not in codigo and "sessao_spark" not in codigo


# ------------------------------------------------------------------ gabarito à mão
# Segue a decisão N3: casamento exato do token cru (sem normalizar).
@pytest.mark.parametrize(
    ("texto", "tokens", "sentimento"),
    [
        ("pessimo quebrou rapido nao recomendo", 5, "neg"),  # 3 neg x 1 pos
        ("nao gostei", 2, "neu"),                 # 1 x 1: sem tratar negação
        ("não gostei", 2, "pos"),                 # "não" acentuado não é "nao"
        ("Ótima entrega!", 2, "neu"),             # nem "Ótima" nem "entrega!" casam
        ("otima, bem,", 2, "neu"),                # pontuação colada impede o casamento
        ("muito ruim", 2, "neu"),                 # intensificador conta como positivo
        ("razoavel cumpre o basico", 4, "neu"),   # 0 x 0
        ("", 0, "neu"),
        ("   ", 0, "neu"),
        ("  otima\tqualidade\n\nruim  ", 3, "pos"),  # tab, quebra e espaços duplos
        ("OTIMA", 1, "neu"),
    ],
)
def test_gabarito(texto: str, tokens: int, sentimento: str) -> None:
    [review] = nlp.analisar([json.dumps({"review_id": "r", "text": texto})])
    assert (review.tokens, review.sentiment) == (tokens, sentimento)


def test_split_nao_e_split_por_espaco() -> None:
    assert nlp.tokenizar(" a  b\t c\n") == ["a", "b", "c"]


# ------------------------------------------------------------------ dados sujos
def test_dados_sujos(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    origem = _jsonl(tmp_path / "reviews.jsonl", [
        {"review_id": "rev-9", "text": "otima"},
        {"review_id": "rev-10", "text": "ruim"},           # "rev-10" < "rev-9" (texto)
        {"review_id": "rev-9", "text": "ruim ruim"},       # duplicada: fica a 1ª
        {"review_id": 5, "text": "otima"},                 # número: chave inválida
        {"review_id": True, "text": "otima"},
        {"review_id": None, "text": "otima"},
        {"review_id": "", "text": "otima"},
        {"review_id": "  ", "text": "otima"},
        {"text": "otima"},
        {"review_id": "rev-a"},                            # sem text
        {"review_id": "rev-b", "text": None},
        {"review_id": "rev-c", "text": 123},
        {"review_id": "rev-d", "text": ""},                # vazio legítimo: sem aviso
        {"review_id": "rev-e", "text": "Ótima não"},
        "{quebrado",
        "[1, 2]",
        "",
        "   ",
    ])
    with caplog.at_level(logging.WARNING, logger="mercadofacil.nlp"):
        resultado = _rodar(origem, tmp_path / "saida.csv")

    assert resultado == [
        ["review_id", "tokens", "sentiment"],
        ["rev-10", "1", "neg"],
        ["rev-9", "1", "pos"],
        ["rev-a", "0", "neu"],
        ["rev-b", "0", "neu"],
        ["rev-c", "0", "neu"],
        ["rev-d", "0", "neu"],
        ["rev-e", "2", "neu"],
    ]
    for trecho in (
        "2 linhas inválidas", "6 reviews sem review_id válido",
        "1 reviews com review_id repetido", "1 reviews sem o campo text",
        "1 reviews com text nulo", "1 reviews com text que não é texto",
        "2 tokens não casam com o léxico, mas casariam",
    ):
        assert trecho in caplog.text, trecho


def test_arquivo_vazio_grava_so_o_cabecalho(tmp_path: Path) -> None:
    origem = tmp_path / "reviews.jsonl"
    origem.write_text("", encoding="utf-8")
    assert _rodar(origem, tmp_path / "s.csv") == [["review_id", "tokens", "sentiment"]]


def test_bom_no_inicio_nao_quebra_a_primeira_linha(tmp_path: Path) -> None:
    origem = tmp_path / "reviews.jsonl"
    origem.write_text('﻿{"review_id": "r1", "text": "otima"}\n', encoding="utf-8")
    assert _rodar(origem, tmp_path / "s.csv")[1] == ["r1", "1", "pos"]


def test_diretorio_sem_reviews_falha(tmp_path: Path) -> None:
    codigo = cli.main(["nlp", "--input", str(tmp_path), "--output", str(tmp_path / "s.csv")])
    assert codigo == 1


# ------------------------------------------------------------------ pipeline
def test_contar_sentimentos_tem_sempre_as_3_chaves() -> None:
    reviews = nlp.analisar([json.dumps({"review_id": "r", "text": "otima"})])
    assert nlp.contar_sentimentos(reviews) == {"neg": 0, "neu": 0, "pos": 1}
    assert nlp.contar_sentimentos([]) == {"neg": 0, "neu": 0, "pos": 0}
