"""Testes do estágio nosql: normalização, round-trip parse/imprimir e consulta."""

from __future__ import annotations

import json
import logging
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings, strategies as st

from mercadofacil import cli
from mercadofacil.estagios import nosql
from mercadofacil.estagios.nosql import (
    CAMPOS,
    CatalogoInvalido,
    ValorInvalido,
    imprimir,
    parse,
)

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"
PRODUTOS = AMOSTRA / "products.json"


# ------------------------------------------------------------------ normalização
@pytest.mark.parametrize(
    ("valor", "esperado"),
    [(2000, 2000), ("2000", 2000), (" 2000 ", 2000), (2000.0, 2000), ("-7", -7)],
)
def test_product_id_normalizado(valor: Any, esperado: int) -> None:
    resultado = nosql.normalizar_product_id(valor)
    assert resultado == esperado and type(resultado) is int


@pytest.mark.parametrize(
    "valor", ["2000.5", 2000.5, True, False, None, "abc", "", float("nan"), [1]],
)
def test_product_id_invalido(valor: Any) -> None:
    with pytest.raises(ValorInvalido):
        nosql.normalizar_product_id(valor)


@pytest.mark.parametrize(
    ("valor", "esperado"),
    [
        (100, 100.0), (99.9, 99.9), ("99.90", 99.9), (" 1e2 ", 100.0), (None, None),
        (".5", 0.5), ("-3", -3.0), ("1E3", 1000.0), ("2000.0", 2000.0),
    ],
)
def test_price_normalizado(valor: Any, esperado: float | None) -> None:
    resultado = nosql.normalizar_price(valor)
    assert resultado == esperado
    assert resultado is None or type(resultado) is float


@pytest.mark.parametrize(
    "valor",
    ["abc", True, "nan", "inf", "Infinity", float("inf"), {"v": 1}, "1_000", "", "1e", "0x10"],
)
def test_price_invalido(valor: Any) -> None:
    with pytest.raises(ValorInvalido):
        nosql.normalizar_price(valor)


def test_ordem_dos_campos_extras_e_ausentes() -> None:
    texto = json.dumps([
        {"stock": 3, "title": "t", "price": "5", "product_id": "9", "brand": "b", "cor": "azul"},
    ])
    (produto,) = parse(texto)
    # == entre dicts ignora a ordem; por isso a ordem é conferida pelas chaves.
    assert list(produto) == [*CAMPOS, "stock", "cor"]
    assert produto == {
        "product_id": 9, "category": None, "brand": "b", "price": 5.0,
        "title": "t", "stock": 3, "cor": "azul",
    }


def test_sem_chave_valida_rejeita_produto_e_campo_invalido_so_anula() -> None:
    texto = json.dumps([
        {"product_id": 1, "category": "a"},
        {"product_id": True, "category": "a"},              # chave inválida: rejeitado
        {"category": "sem id"},                             # sem chave: rejeitado
        "não é objeto",                                     # rejeitado
        {"product_id": 2, "category": 123},                 # category anulada
        {"product_id": 3, "category": "a", "price": "abc", "brand": 7, "title": []},
    ])
    analise = nosql.analisar(texto)
    assert [p["product_id"] for p in analise.produtos] == [1, 2, 3]
    assert [r.posicao for r in analise.rejeicoes] == [1, 2, 3]
    assert all(r.motivo for r in analise.rejeicoes)
    assert [(a.posicao, a.campo) for a in analise.anulacoes] == [
        (4, "category"), (5, "brand"), (5, "price"), (5, "title"),
    ]
    _, sem_categoria, com_campos_ruins = analise.produtos
    assert sem_categoria["category"] is None
    # Como no stream: o campo ruim vira null, a categoria válida continua.
    assert com_campos_ruins == {
        "product_id": 3, "category": "a", "brand": None, "price": None, "title": None,
    }


@pytest.mark.parametrize(
    "texto",
    ["não é json", '{"product_id": 1}', "[{\"product_id\": 1, \"price\": NaN}]", ""],
)
def test_erro_estrutural_levanta_catalogo_invalido(texto: str) -> None:
    with pytest.raises(CatalogoInvalido):
        parse(texto)


# ------------------------------------------------------------------ round-trip
def test_print_parse_x_difere_de_x_mas_a_propriedade_vale() -> None:
    # Entrada legítima com id texto, preço inteiro e campos fora de ordem.
    x = '[{"title": "t", "product_id": "2000", "price": 100, "category": "c", "brand": "b"}]'
    assert imprimir(parse(x)) != x
    assert parse(imprimir(parse(x))) == parse(x)


def test_amostra_volta_byte_a_byte() -> None:
    # O printer usa o mesmo formato do gerador: para o arquivo canônico, até
    # print(parse(x)) == x vale.
    bruto = PRODUTOS.read_text(encoding="utf-8")
    assert imprimir(parse(bruto)) == bruto


_texto = st.text(
    alphabet=st.characters(blacklist_categories=("Cs",)), max_size=12,
) | st.sampled_from(["ação", "Eletrônicos", "😀 emoji", "aspas \" e \\ barra"])
_extra_valor = st.none() | st.booleans() | st.integers() | _texto | st.floats(
    allow_nan=False, allow_infinity=False,
)
_product_id = (
    st.integers(-10**9, 10**9)
    | st.integers(-10**9, 10**9).map(str)
    | st.integers(-10**6, 10**6).map(float)
    | st.sampled_from(["2000.5", True, None, "abc", 1.5])  # chave inválida: produto sai
)
_price = (
    st.floats(allow_nan=False, allow_infinity=False)
    | st.integers(-10**6, 10**6)
    | st.floats(allow_nan=False, allow_infinity=False).map(repr)
    | st.none()
    | st.sampled_from(["abc", True, "1_000"])  # inválidos: o campo vira null
)
_campo_texto = _texto | st.none() | st.just(7)  # 7: tipo errado, o campo vira null


@st.composite
def _produto_bruto(draw: st.DrawFn) -> dict[str, Any]:
    pares = [
        ("product_id", draw(_product_id)),
        ("category", draw(_campo_texto)),
        ("brand", draw(_campo_texto)),
        ("price", draw(_price)),
        ("title", draw(_campo_texto)),
    ]
    pares = [par for par in pares if par[0] == "product_id" or draw(st.booleans())]
    extras = draw(st.dictionaries(
        _texto.filter(lambda k: k not in CAMPOS), _extra_valor, max_size=2,
    ))
    pares += list(extras.items())
    return dict(draw(st.permutations(pares)))  # campos em ordem aleatória


@st.composite
def _catalogo_texto(draw: st.DrawFn) -> str:
    produtos = draw(st.lists(_produto_bruto(), max_size=8))
    return json.dumps(
        produtos,
        indent=draw(st.sampled_from([None, 0, 2, 4])),
        ensure_ascii=draw(st.booleans()),
        separators=draw(st.sampled_from([None, (",", ":"), (" , ", " : ")])),
    )


# derandomize: os mesmos 300 catálogos em toda execução (hypothesis fixado no
# requirements.txt), para a suíte e os números do DECISOES.md serem reproduzíveis.
@settings(max_examples=300, deadline=None, derandomize=True)
@given(x=_catalogo_texto())
def test_propriedade_round_trip(x: str) -> None:
    uma_vez = parse(x)
    duas_vezes = parse(imprimir(uma_vez))
    assert duas_vezes == uma_vez
    # A igualdade de dicts ignora a ordem: confere a ordem das chaves também.
    assert [list(p) for p in duas_vezes] == [list(p) for p in uma_vez]
    for produto in duas_vezes:
        assert tuple(produto)[:5] == CAMPOS
        assert type(produto["product_id"]) is int
        assert produto["price"] is None or type(produto["price"]) is float


# ------------------------------------------------------------------ consulta e estágio
def _rodar(origem: Path, tmp_path: Path) -> tuple[str, dict[str, int]]:
    destino = tmp_path / "catalog_query.json"
    assert cli.main(["nosql", "--input", str(origem), "--output", str(destino)]) == 0
    texto = destino.read_text(encoding="utf-8")
    return texto, json.loads(texto)


@pytest.mark.parametrize("entrada", ["arquivo", "diretorio"])
def test_estagio_na_amostra(entrada: str, tmp_path: Path) -> None:
    origem = PRODUTOS if entrada == "arquivo" else AMOSTRA
    texto, resultado = _rodar(origem, tmp_path)
    oraculo = Counter(p["category"] for p in json.loads(PRODUTOS.read_text(encoding="utf-8")))
    assert resultado == dict(oraculo)
    assert list(resultado) == sorted(resultado), "chaves ordenadas"
    assert texto.endswith("\n")


def test_consulta_e_um_pipeline_de_agregacao() -> None:
    estagios = [next(iter(estagio)) for estagio in nosql.PIPELINE_PRODUTOS_POR_CATEGORIA]
    assert estagios == ["$match", "$group", "$sort"]


def test_ordem_do_arquivo_nao_depende_do_sort(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Quem garante a ordem do arquivo é o escrever_json (sort_keys), não o $sort.
    invertido = [*nosql.PIPELINE_PRODUTOS_POR_CATEGORIA[:-1], {"$sort": {"_id": -1}}]
    monkeypatch.setattr(nosql, "PIPELINE_PRODUTOS_POR_CATEGORIA", invertido)
    texto, _ = _rodar(PRODUTOS, tmp_path)
    monkeypatch.undo()
    (tmp_path / "b").mkdir()
    esperado, _ = _rodar(PRODUTOS, tmp_path / "b")
    assert texto == esperado


def test_estagio_duplicado_e_sem_categoria_ficam_fora_com_aviso(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    origem = tmp_path / "products.json"
    origem.write_text(json.dumps([
        {"product_id": 1, "category": "livros"},
        {"product_id": "1", "category": "moda"},   # mesmo _id depois de normalizar
        {"product_id": 2, "category": "livros"},
        {"product_id": 3, "category": None},
        {"product_id": 4},
        {"product_id": "x", "category": "moda"},   # inválido
        {"product_id": 5, "category": "Moda"},     # caixa diferente = outra categoria
        {"product_id": 6, "category": ""},         # texto vazio = sem categoria
        {"product_id": 7, "category": "livros", "price": "abc"},  # contado; price anulado
    ]), encoding="utf-8")
    with caplog.at_level(logging.WARNING, logger="mercadofacil.nosql"):
        _, resultado = _rodar(origem, tmp_path)
    assert resultado == {"Moda": 1, "livros": 3}
    assert "já existe" in caplog.text
    assert "3 produtos sem categoria" in caplog.text
    assert "posição 5 rejeitado" in caplog.text
    assert "posição 8: campo price anulado" in caplog.text


def test_estagio_catalogo_vazio_gera_objeto_vazio(tmp_path: Path) -> None:
    origem = tmp_path / "products.json"
    origem.write_text("[]", encoding="utf-8")
    texto, resultado = _rodar(origem, tmp_path)
    assert resultado == {} and texto == "{}\n"


def test_estagio_catalogo_invalido_falha_sem_saida(tmp_path: Path) -> None:
    origem = tmp_path / "products.json"
    origem.write_text('{"product_id": 1}', encoding="utf-8")
    destino = tmp_path / "catalog_query.json"
    assert cli.main(["nosql", "--input", str(origem), "--output", str(destino)]) == 1
    assert not destino.exists()
