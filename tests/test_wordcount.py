"""Testes do estágio wordcount (MapReduce em Python puro)."""

from __future__ import annotations

import csv
from collections import Counter
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

from mercadofacil import cli
from mercadofacil.estagios import wordcount as wc

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"


def _oraculo(texto: str) -> dict[str, int]:
    """Contagem independente do MapReduce: Counter sobre o texto inteiro."""
    return dict(Counter(texto.split()))


# ------------------------------------------------------------------ 1. split
def test_split_usa_linhas_inteiras_e_nao_perde_linhas() -> None:
    linhas = [f"l{i}\n" for i in range(10)]
    splits = wc.dividir_em_splits(linhas, 4)
    assert [len(s) for s in splits] == [4, 4, 2]
    assert [linha for s in splits for linha in s] == linhas


def test_split_rejeita_tamanho_invalido() -> None:
    with pytest.raises(ValueError):
        wc.dividir_em_splits(["a"], 0)


# ------------------------------------------------------------------ 2. map
def test_map_tokeniza_como_str_split() -> None:
    # split() separa por qualquer espaço em branco e descarta vazios;
    # split(" ") geraria ['a', '', 'b\tc\n'].
    assert wc.mapear(["a  b\tc\n"]) == [("a", 1), ("b", 1), ("c", 1)]


def test_map_linha_vazia_ou_so_espacos_nao_gera_token() -> None:
    assert wc.mapear(["\n", "   \t \n", ""]) == []


def test_map_preserva_maiusculas_e_pontuacao() -> None:
    pares = wc.mapear(["Tenis tenis tenis,\n"])
    assert pares == [("Tenis", 1), ("tenis", 1), ("tenis,", 1)]


# ------------------------------------------------------------------ 3. combiner e 5. reduce
def test_combiner_soma_repetidas_dentro_do_split() -> None:
    pares = wc.mapear(["tenis acme tenis\n", "tenis\n"])
    assert wc.combinar(pares) == [("acme", 1), ("tenis", 3)]


def test_reduce_soma_parciais_em_vez_de_contar() -> None:
    # Com combiner, chegam somas parciais: contar os itens daria 3.
    assert wc.reduzir("tenis", [3, 1, 2]) == ("tenis", 6)


# ------------------------------------------------------------------ 4. shuffle
def test_shuffle_agrupa_por_chave_entre_maps_e_ordena() -> None:
    saida_map1 = [("b", 2), ("a", 1)]
    saida_map2 = [("a", 3)]
    assert wc.embaralhar([saida_map1, saida_map2]) == [("a", [1, 3]), ("b", [2])]


# ------------------------------------------------------------------ job completo
def test_combiner_reduz_pares_no_shuffle_na_amostra() -> None:
    linhas = (AMOSTRA / "titles.txt").read_text(encoding="utf-8").splitlines(True)
    com, m_com = wc.contar_palavras(linhas, usar_combiner=True)
    sem, m_sem = wc.contar_palavras(linhas, usar_combiner=False)
    assert com == sem
    assert m_com.splits == 3  # 10 títulos, 4 por split
    assert m_com.pares_emitidos_pelo_map == m_sem.pares_emitidos_pelo_map
    assert m_sem.pares_no_shuffle == m_sem.pares_emitidos_pelo_map
    assert m_com.pares_no_shuffle < m_sem.pares_no_shuffle


palavras = st.sampled_from(["a", "B", "tenis", "tenis,", "ação", "Z", "xé"])
linhas_st = st.lists(
    st.lists(palavras, max_size=6).map(lambda ps: " ".join(ps) + "\n"), max_size=15,
)


@settings(max_examples=200, deadline=None)
@given(linhas=linhas_st, linhas_por_split=st.integers(1, 6), usar_combiner=st.booleans())
def test_mapreduce_igual_ao_oraculo(
    linhas: list[str], linhas_por_split: int, usar_combiner: bool,
) -> None:
    contagens, _ = wc.contar_palavras(linhas, linhas_por_split, usar_combiner)
    assert dict(contagens) == _oraculo("".join(linhas))
    # O reducer entrega as chaves já em ordem de palavra.
    assert [p for p, _ in contagens] == sorted(p for p, _ in contagens)


# ------------------------------------------------------------------ 6. ordenação final
def test_ordenacao_count_desc_e_word_asc_no_empate() -> None:
    assert wc.ordenar_resultado([("b", 2), ("a", 2), ("c", 5)]) == [
        ("c", 5), ("a", 2), ("b", 2),
    ]


def test_ordenacao_por_code_point() -> None:
    # Maiúsculas antes de minúsculas; acentuadas depois de "z".
    pares = [("é", 1), ("z", 1), ("a", 1), ("Z", 1)]
    assert [p for p, _ in wc.ordenar_resultado(pares)] == ["Z", "a", "z", "é"]


# ------------------------------------------------------------------ estágio (CLI)
def _ler_csv(caminho: Path) -> list[list[str]]:
    with caminho.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


@pytest.mark.parametrize("entrada", ["arquivo", "diretorio"])
def test_estagio_na_amostra(entrada: str, tmp_path: Path) -> None:
    origem = AMOSTRA / "titles.txt" if entrada == "arquivo" else AMOSTRA
    destino = tmp_path / "wordcount.csv"
    assert cli.main(["wordcount", "--input", str(origem), "--output", str(destino)]) == 0

    bruto = destino.read_bytes()
    assert b"\r" not in bruto
    linhas = _ler_csv(destino)
    assert linhas[0] == ["word", "count"]

    corpo = [(w, int(c)) for w, c in linhas[1:]]
    esperado = _oraculo((AMOSTRA / "titles.txt").read_text(encoding="utf-8"))
    assert dict(corpo) == esperado
    assert len(corpo) == len(esperado), "palavra repetida no CSV"
    contagens = [c for _, c in corpo]
    assert contagens == sorted(contagens, reverse=True)
    for (w1, c1), (w2, c2) in zip(corpo, corpo[1:]):
        if c1 == c2:
            assert w1 < w2


def test_estagio_token_com_virgula_e_aspas_sobrevive_ao_csv(tmp_path: Path) -> None:
    origem = tmp_path / "titles.txt"
    origem.write_text('tenis, "mega" tenis,\n\n   \n', encoding="utf-8")
    destino = tmp_path / "wordcount.csv"
    assert cli.main(["wordcount", "--input", str(origem), "--output", str(destino)]) == 0
    assert _ler_csv(destino) == [["word", "count"], ["tenis,", "2"], ['"mega"', "1"]]


@pytest.mark.parametrize(
    "conteudo",
    [
        "\ufefftenis acme\ntenis\n".encode("utf-8"),  # UTF-8 com BOM
        b"tenis acme\r\ntenis\r\n",                    # quebras de linha do Windows
    ],
    ids=["bom", "crlf"],
)
def test_estagio_bom_e_crlf_nao_alteram_as_palavras(conteudo: bytes, tmp_path: Path) -> None:
    origem = tmp_path / "titles.txt"
    origem.write_bytes(conteudo)
    destino = tmp_path / "wordcount.csv"
    assert cli.main(["wordcount", "--input", str(origem), "--output", str(destino)]) == 0
    assert _ler_csv(destino) == [["word", "count"], ["tenis", "2"], ["acme", "1"]]


def test_estagio_arquivo_vazio_grava_so_cabecalho(tmp_path: Path) -> None:
    origem = tmp_path / "titles.txt"
    origem.write_text("", encoding="utf-8")
    destino = tmp_path / "wordcount.csv"
    assert cli.main(["wordcount", "--input", str(origem), "--output", str(destino)]) == 0
    assert destino.read_text(encoding="utf-8") == "word,count\n"


def test_estagio_diretorio_sem_titles_falha(tmp_path: Path) -> None:
    destino = tmp_path / "wordcount.csv"
    assert cli.main(["wordcount", "--input", str(tmp_path), "--output", str(destino)]) == 1
    assert not destino.exists()
