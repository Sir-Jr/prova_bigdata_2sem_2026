"""Banco de documentos mínimo, em memória (modelo de documentos do NoSQL).

Sem servidor e sem bibliotecas extras: o container não tem rede, e o
``requirements.txt`` não inclui MongoDB, mongomock nem outro banco. A coleção
imita o essencial de uma coleção do MongoDB:

- cada documento é um ``dict`` (JSON), com uma chave única (o papel do
  ``_id``) e um índice único sobre ela;
- ``inserir`` rejeita chave duplicada (como o ``DuplicateKeyError``);
- ``buscar(filtro)`` devolve os documentos que casam com o filtro;
- ``agregar(pipeline)`` executa um **pipeline de agregação**, uma lista de
  estágios em forma de dado, como no MongoDB::

      [{"$match": {...}}, {"$group": {...}}, {"$sort": {...}}]

Só os operadores necessários estão implementados; qualquer outro gera
``OperadorNaoSuportado`` em vez de ser ignorado em silêncio.

Operadores suportados:

- filtro (``buscar`` e ``$match``): igualdade (``{"campo": valor}``),
  ``{"campo": {"$ne": valor}}``, ``{"campo": {"$nin": [valores]}}`` e
  ``{"campo": {"$exists": bool}}``. Como no MongoDB, um campo ausente é
  tratado como ``None`` na igualdade, no ``$ne`` e no ``$nin``;
- ``$group``: ``{"_id": "$campo" | constante, "saida": {"$sum": 1 | "$campo"}}``;
- ``$sort``: ``{"campo": 1 | -1, ...}``; ``None`` vem antes dos demais valores.

As comparações seguem a semântica do Python, não a do BSON: ``True == 1``
(um filtro ``{"x": 1}`` casa com ``x: true``) e um ``$sort`` sobre tipos
misturados levanta ``TypeError`` em vez de usar a ordem entre tipos do MongoDB.
"""

from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

Documento = dict[str, Any]


class ChaveDuplicada(ValueError):
    """Já existe um documento com a mesma chave (índice único)."""


class OperadorNaoSuportado(ValueError):
    """Estágio ou operador de consulta que esta coleção não implementa."""


def _valor(documento: Mapping[str, Any], expressao: Any) -> Any:
    """Resolve ``"$campo"`` para o valor do campo; outras expressões são constantes."""
    if isinstance(expressao, str) and expressao.startswith("$"):
        return documento.get(expressao[1:])
    return expressao


def _casa(documento: Mapping[str, Any], filtro: Mapping[str, Any]) -> bool:
    """Diz se o documento satisfaz todas as condições do filtro (E lógico)."""
    for campo, condicao in filtro.items():
        valor = documento.get(campo)
        if isinstance(condicao, Mapping):
            for operador, argumento in condicao.items():
                if operador == "$ne":
                    if valor == argumento:
                        return False
                elif operador == "$nin":
                    if valor in argumento:
                        return False
                elif operador == "$exists":
                    if (campo in documento) != bool(argumento):
                        return False
                else:
                    raise OperadorNaoSuportado(f"operador de filtro {operador!r}")
        elif valor != condicao:
            return False
    return True


def _match(documentos: list[Documento], filtro: Mapping[str, Any]) -> list[Documento]:
    return [doc for doc in documentos if _casa(doc, filtro)]


def _group(documentos: list[Documento], especificacao: Mapping[str, Any]) -> list[Documento]:
    if "_id" not in especificacao:
        raise OperadorNaoSuportado("$group exige o campo _id")
    acumuladores = {nome: expr for nome, expr in especificacao.items() if nome != "_id"}
    for nome, expr in acumuladores.items():
        if not (isinstance(expr, Mapping) and list(expr) == ["$sum"]):
            raise OperadorNaoSuportado(f"acumulador de {nome!r}: só $sum é suportado")

    grupos: dict[Any, Documento] = {}  # ordem da primeira ocorrência
    for doc in documentos:
        chave = _valor(doc, especificacao["_id"])
        grupo = grupos.setdefault(chave, {"_id": chave, **{n: 0 for n in acumuladores}})
        for nome, expr in acumuladores.items():
            parcela = _valor(doc, expr["$sum"])
            if isinstance(parcela, (int, float)) and not isinstance(parcela, bool):
                grupo[nome] += parcela  # como no MongoDB, não numéricos não somam
    return list(grupos.values())


def _sort(documentos: list[Documento], especificacao: Mapping[str, int]) -> list[Documento]:
    resultado = list(documentos)
    # Ordenações estáveis da última chave para a primeira = ordem composta.
    for campo, direcao in reversed(list(especificacao.items())):
        if direcao not in (1, -1):
            raise OperadorNaoSuportado(f"$sort de {campo!r} deve ser 1 ou -1")
        resultado.sort(
            key=lambda doc: (doc.get(campo) is not None, doc.get(campo)),
            reverse=direcao == -1,
        )
    return resultado


_ESTAGIOS = {"$match": _match, "$group": _group, "$sort": _sort}


class Colecao:
    """Coleção de documentos em memória com índice único sobre ``campo_chave``."""

    def __init__(self, nome: str, campo_chave: str = "_id") -> None:
        self.nome = nome
        self.campo_chave = campo_chave
        self._documentos: dict[Any, Documento] = {}  # índice único: chave -> documento

    def __len__(self) -> int:
        return len(self._documentos)

    def inserir(self, documento: Mapping[str, Any]) -> Any:
        """Insere uma cópia do documento e devolve a sua chave.

        Levanta ``KeyError`` se faltar a chave e ``ChaveDuplicada`` se ela já
        existir; o documento já guardado não é alterado.
        """
        if self.campo_chave not in documento:
            raise KeyError(f"documento sem o campo chave {self.campo_chave!r}")
        chave = documento[self.campo_chave]
        if chave in self._documentos:
            raise ChaveDuplicada(f"{self.campo_chave}={chave!r} já existe em {self.nome}")
        self._documentos[chave] = copy.deepcopy(dict(documento))
        return chave

    def inserir_varios(self, documentos: Iterable[Mapping[str, Any]]) -> list[Any]:
        """Insere em ordem; para no primeiro erro (como ``insert_many`` ordenado)."""
        return [self.inserir(doc) for doc in documentos]

    def buscar(self, filtro: Mapping[str, Any] | None = None) -> list[Documento]:
        """Devolve cópias dos documentos que casam com o filtro, em ordem de inserção."""
        return copy.deepcopy(_match(list(self._documentos.values()), filtro or {}))

    def agregar(self, pipeline: Sequence[Mapping[str, Any]]) -> list[Documento]:
        """Executa o pipeline estágio a estágio, sem alterar os documentos guardados."""
        documentos = copy.deepcopy(list(self._documentos.values()))
        for estagio in pipeline:
            if len(estagio) != 1:
                raise OperadorNaoSuportado(f"estágio deve ter um só operador: {estagio!r}")
            (operador, argumento), = estagio.items()
            if operador not in _ESTAGIOS:
                raise OperadorNaoSuportado(f"estágio {operador!r}")
            documentos = _ESTAGIOS[operador](documentos, argumento)
        return documentos
