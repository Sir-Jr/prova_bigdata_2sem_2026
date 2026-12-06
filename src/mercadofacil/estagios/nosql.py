"""Estágio ``nosql``: catálogo no modelo de documentos e contagem por agregação.

Contrato (README, "NoSQL"):

- entrada: ``products.json`` (array de produtos); saída: ``catalog_query.json``,
  um objeto ``{categoria: quantidade_de_produtos}`` com chaves ordenadas;
- a contagem é uma consulta/agregação no modelo NoSQL escolhido;
- round-trip: ``parse(imprimir(parse(x))) == parse(x)``; o parser normaliza
  ``product_id`` para ``int``, ``price`` para ``float`` e mantém a ordem de
  campos ``product_id, category, brand, price, title``.

Fluxo::

    products.json ─ parse ─► catálogo normalizado ─ inserir ─► Colecao "produtos"
                                                               (_id = product_id)
    Colecao.agregar(PIPELINE_PRODUTOS_POR_CATEGORIA) ─► {categoria: n} ─► catalog_query.json
"""

from __future__ import annotations

import json
import logging
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mercadofacil.documentos import ChaveDuplicada, Colecao
from mercadofacil.saida import escrever_json

NOME_ARQUIVO = "products.json"

# Ordem fixa dos campos de um produto (contrato). Campos extras vêm depois.
CAMPOS = ("product_id", "category", "brand", "price", "title")
CAMPOS_TEXTO = ("category", "brand", "title")

# A consulta, como dado: o mesmo pipeline que rodaria num MongoDB
# (db.produtos.aggregate(...)). Produtos sem categoria (nula, ausente ou texto
# vazio) ficam fora da contagem; a regra fica na consulta, não no dado.
# O $sort mantém a consulta igual à do MongoDB, mas quem garante a ordem do
# catalog_query.json é o escrever_json (sort_keys). As duas ordens coincidem
# (code point); trocar o $sort para -1 não muda o arquivo.
SEM_CATEGORIA: list[Any] = [None, ""]
PIPELINE_PRODUTOS_POR_CATEGORIA: list[dict[str, Any]] = [
    {"$match": {"category": {"$nin": SEM_CATEGORIA}}},
    {"$group": {"_id": "$category", "quantidade": {"$sum": 1}}},
    {"$sort": {"_id": 1}},
]

Produto = dict[str, Any]

log = logging.getLogger("mercadofacil.nosql")

_INTEIRO = re.compile(r"[+-]?\d+")
# Literal decimal: recusa o que o float() aceitaria a mais ("1_000", "nan", "inf").
_DECIMAL = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?")


class CatalogoInvalido(ValueError):
    """O texto não é um catálogo: não é JSON válido ou não é um array."""


class ValorInvalido(ValueError):
    """Um campo de um produto não pode ser normalizado."""


@dataclass(frozen=True)
class Rejeicao:
    """Produto que ficou fora do catálogo, com a posição no array e o motivo."""

    posicao: int
    motivo: str


@dataclass(frozen=True)
class Anulacao:
    """Campo inválido que virou ``null``; o produto continua no catálogo."""

    posicao: int
    campo: str
    motivo: str


@dataclass(frozen=True)
class Analise:
    """Resultado do parse com o registro do que foi rejeitado ou anulado."""

    produtos: list[dict[str, Any]]
    rejeicoes: list[Rejeicao]
    anulacoes: list[Anulacao]


# ------------------------------------------------------------------ normalização
def normalizar_product_id(valor: Any) -> int:
    """``2000``, ``"2000"`` e ``2000.0`` viram ``2000``; o resto é inválido.

    ``bool`` é testado antes de ``int`` porque, em Python, ``True`` é um ``int``.
    """
    if isinstance(valor, bool):
        raise ValorInvalido(f"product_id booleano: {valor!r}")
    if isinstance(valor, int):
        return valor
    if isinstance(valor, float):
        if math.isfinite(valor) and valor.is_integer():
            return int(valor)
        raise ValorInvalido(f"product_id não inteiro: {valor!r}")
    if isinstance(valor, str) and _INTEIRO.fullmatch(valor.strip()):
        return int(valor.strip())
    raise ValorInvalido(f"product_id inválido: {valor!r}")


def normalizar_price(valor: Any) -> float | None:
    """``100`` → ``100.0``, ``"99.90"`` → ``99.9``; ``None`` continua ``None``.

    Recusa booleanos, valores não finitos (NaN, infinito) e texto que não seja
    um literal decimal (ex.: ``"abc"``, ``"1_000"``, ``"nan"``).
    """
    if valor is None:
        return None
    if isinstance(valor, bool):
        raise ValorInvalido(f"price booleano: {valor!r}")
    if isinstance(valor, (int, float)):
        numero = float(valor)
    elif isinstance(valor, str):
        if not _DECIMAL.fullmatch(valor.strip()):
            raise ValorInvalido(f"price não numérico: {valor!r}")
        numero = float(valor.strip())
    else:
        raise ValorInvalido(f"price inválido: {valor!r}")
    if not math.isfinite(numero):
        raise ValorInvalido(f"price não finito: {valor!r}")
    return numero


def _normalizar_texto(campo: str, valor: Any) -> str | None:
    if valor is None or isinstance(valor, str):
        return valor
    raise ValorInvalido(f"{campo} deve ser texto ou null: {valor!r}")


def normalizar_produto(bruto: Any) -> tuple[Produto, list[tuple[str, str]]]:
    """Devolve o produto normalizado e a lista ``(campo, motivo)`` dos anulados.

    Os 5 campos vêm na ordem do contrato e os extras depois. Um campo ausente
    vira ``None``. Um ``price``, ``category``, ``brand`` ou ``title`` inválido
    também vira ``None`` e é registrado; o produto continua (como o evento com
    campo inválido no ``stream``). Só o produto sem chave válida é rejeitado:
    não é objeto, não tem ``product_id`` ou o ``product_id`` é inválido.
    """
    if not isinstance(bruto, dict):
        raise ValorInvalido(f"produto deve ser um objeto JSON: {bruto!r}")
    if "product_id" not in bruto:
        raise ValorInvalido("produto sem product_id")
    produto: Produto = {"product_id": normalizar_product_id(bruto["product_id"])}
    anulados: list[tuple[str, str]] = []
    for campo in CAMPOS[1:]:
        normalizar = normalizar_price if campo == "price" else (
            lambda valor, campo=campo: _normalizar_texto(campo, valor)
        )
        try:
            produto[campo] = normalizar(bruto.get(campo))
        except ValorInvalido as erro:
            produto[campo] = None
            anulados.append((campo, str(erro)))
    for campo, valor in bruto.items():  # extras, na ordem original
        if campo not in CAMPOS:
            produto[campo] = valor
    return produto, anulados


# ------------------------------------------------------------------ parse / imprimir
def _recusar_constante(nome: str) -> float:
    raise CatalogoInvalido(f"{nome} não é JSON válido")


def analisar(texto: str) -> Analise:
    """Lê o texto do catálogo e devolve produtos, rejeições e anulações.

    Erro estrutural (não é JSON, não é array, ``NaN``/``Infinity``) levanta
    ``CatalogoInvalido``. Um produto sem chave válida fica fora, com o motivo,
    sem derrubar o catálogo inteiro; um campo inválido vira ``null``.
    """
    try:
        dados = json.loads(texto, parse_constant=_recusar_constante)
    except json.JSONDecodeError as erro:
        raise CatalogoInvalido(f"JSON inválido: {erro}") from erro
    if not isinstance(dados, list):
        raise CatalogoInvalido(f"o catálogo deve ser um array, veio {type(dados).__name__}")

    analise = Analise(produtos=[], rejeicoes=[], anulacoes=[])
    for posicao, bruto in enumerate(dados):
        try:
            produto, anulados = normalizar_produto(bruto)
        except ValorInvalido as erro:
            analise.rejeicoes.append(Rejeicao(posicao, str(erro)))
            continue
        analise.produtos.append(produto)
        analise.anulacoes.extend(Anulacao(posicao, c, m) for c, m in anulados)
    return analise


def parse(texto: str) -> list[Produto]:
    """Parser do catálogo: texto JSON → lista de produtos normalizados."""
    return analisar(texto).produtos


def imprimir(catalogo: list[Produto]) -> str:
    """Printer do catálogo: lista de produtos → texto JSON.

    Sem ``sort_keys`` (preserva a ordem dos campos) e sem arredondar ``price``:
    o ``json`` usa o ``repr`` do float, a menor representação que volta
    exatamente ao mesmo valor. É o mesmo formato do ``products.json`` gerado.
    """
    return json.dumps(catalogo, ensure_ascii=False, indent=2, allow_nan=False) + "\n"


# ------------------------------------------------------------------ consulta
def carregar_colecao(produtos: list[Produto]) -> tuple[Colecao, int]:
    """Insere os produtos na coleção; devolve a coleção e quantos eram duplicados."""
    colecao = Colecao("produtos", campo_chave="product_id")
    duplicados = 0
    for produto in produtos:
        try:
            colecao.inserir(produto)
        except ChaveDuplicada as erro:
            duplicados += 1
            log.warning("produto rejeitado: %s (fica o primeiro)", erro)
    return colecao, duplicados


def produtos_por_categoria(colecao: Colecao) -> dict[str, int]:
    """Executa a agregação e devolve ``{categoria: quantidade}``."""
    return {
        grupo["_id"]: grupo["quantidade"]
        for grupo in colecao.agregar(PIPELINE_PRODUTOS_POR_CATEGORIA)
    }


# ------------------------------------------------------------------ estágio
def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``products.json`` ou o diretório que o contém."""
    if entrada.is_dir():
        arquivo = entrada / NOME_ARQUIVO
        if not arquivo.is_file():
            raise FileNotFoundError(f"{NOME_ARQUIVO} não encontrado em {entrada}")
        return arquivo
    return entrada


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)
    analise = analisar(arquivo.read_text(encoding="utf-8-sig"))
    for rejeicao in analise.rejeicoes:
        log.warning("produto na posição %d rejeitado: %s", rejeicao.posicao, rejeicao.motivo)
    for anulacao in analise.anulacoes:
        log.warning(
            "produto na posição %d: campo %s anulado (%s)",
            anulacao.posicao, anulacao.campo, anulacao.motivo,
        )

    colecao, duplicados = carregar_colecao(analise.produtos)
    com_categoria = len(colecao.buscar({"category": {"$nin": SEM_CATEGORIA}}))
    if len(colecao) > com_categoria:
        log.warning(
            "%d produtos sem categoria (nula, ausente ou vazia) ficam fora da contagem",
            len(colecao) - com_categoria,
        )

    resultado = produtos_por_categoria(colecao)
    log.info(
        "coleção 'produtos': %d documentos (%d rejeitados, %d duplicados, "
        "%d campos anulados); %d categorias",
        len(colecao), len(analise.rejeicoes), duplicados, len(analise.anulacoes),
        len(resultado),
    )
    escrever_json(saida, resultado)
