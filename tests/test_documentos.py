"""Testes da coleção de documentos em memória (documentos.py)."""

from __future__ import annotations

import pytest

from mercadofacil.documentos import ChaveDuplicada, Colecao, OperadorNaoSuportado


@pytest.fixture
def colecao() -> Colecao:
    c = Colecao("produtos", campo_chave="product_id")
    c.inserir_varios([
        {"product_id": 1, "category": "livros", "price": 10.0},
        {"product_id": 2, "category": "moda", "price": 5.5},
        {"product_id": 3, "category": "livros", "price": 2.5},
        {"product_id": 4, "category": None, "price": 1.0},
        {"product_id": 5, "price": 3.0},  # sem o campo category
    ])
    return c


def test_inserir_rejeita_chave_duplicada_e_mantem_o_primeiro(colecao: Colecao) -> None:
    with pytest.raises(ChaveDuplicada):
        colecao.inserir({"product_id": 1, "category": "outra"})
    assert len(colecao) == 5
    assert colecao.buscar({"product_id": 1})[0]["category"] == "livros"


def test_inserir_exige_campo_chave() -> None:
    with pytest.raises(KeyError):
        Colecao("x", campo_chave="product_id").inserir({"category": "a"})


def test_buscar_igualdade_ne_e_exists(colecao: Colecao) -> None:
    ids = lambda docs: [d["product_id"] for d in docs]  # noqa: E731
    assert ids(colecao.buscar({"category": "livros"})) == [1, 3]
    # Como no MongoDB: campo ausente conta como None na igualdade e no $ne.
    assert ids(colecao.buscar({"category": None})) == [4, 5]
    assert ids(colecao.buscar({"category": {"$ne": None}})) == [1, 2, 3]
    assert ids(colecao.buscar({"category": {"$exists": False}})) == [5]
    assert ids(colecao.buscar({"category": {"$nin": [None, "moda"]}})) == [1, 3]
    assert ids(colecao.buscar()) == [1, 2, 3, 4, 5]


def test_buscar_devolve_copias(colecao: Colecao) -> None:
    colecao.buscar({"product_id": 1})[0]["category"] = "alterado"
    assert colecao.buscar({"product_id": 1})[0]["category"] == "livros"


def test_agregar_group_sum_e_sort(colecao: Colecao) -> None:
    pipeline = [
        {"$match": {"category": {"$ne": None}}},
        {"$group": {"_id": "$category", "n": {"$sum": 1}, "total": {"$sum": "$price"}}},
        {"$sort": {"n": -1, "_id": 1}},
    ]
    assert colecao.agregar(pipeline) == [
        {"_id": "livros", "n": 2, "total": 12.5},
        {"_id": "moda", "n": 1, "total": 5.5},
    ]


def test_agregar_group_inclui_nulo_sem_match(colecao: Colecao) -> None:
    resultado = colecao.agregar([
        {"$group": {"_id": "$category", "n": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ])
    # None vem antes dos demais valores no $sort ascendente.
    assert resultado == [
        {"_id": None, "n": 2}, {"_id": "livros", "n": 2}, {"_id": "moda", "n": 1},
    ]


def test_agregar_nao_altera_documentos_guardados(colecao: Colecao) -> None:
    antes = colecao.buscar()
    colecao.agregar([{"$group": {"_id": None, "n": {"$sum": 1}}}])
    assert colecao.buscar() == antes


@pytest.mark.parametrize(
    "pipeline",
    [
        [{"$project": {"x": 1}}],                               # estágio desconhecido
        [{"$match": {"price": {"$gt": 1}}}],                    # operador desconhecido
        [{"$group": {"_id": "$category", "m": {"$avg": "$price"}}}],
        [{"$group": {"n": {"$sum": 1}}}],                       # $group sem _id
        [{"$sort": {"price": 0}}],
        [{"$match": {}, "$sort": {"_id": 1}}],                  # dois operadores num estágio
    ],
)
def test_operador_nao_suportado_falha_em_vez_de_ignorar(
    colecao: Colecao, pipeline: list,
) -> None:
    with pytest.raises(OperadorNaoSuportado):
        colecao.agregar(pipeline)
