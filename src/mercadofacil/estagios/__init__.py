"""Registro dos 11 estágios da prova.

Cada estágio é um módulo deste pacote com uma função ``executar``:

- estágios comuns: ``executar(entrada: Path, saida: Path) -> None``;
- estágio ``api``: ``executar(entrada: Path, porta: int) -> None``.

O módulo só é importado quando o estágio é chamado (import sob demanda), para
que estágios sem Spark não paguem o custo de subir a JVM.
"""

from __future__ import annotations

import importlib
from typing import Callable

# Nome do estágio na linha de comando -> nome do módulo neste pacote.
ESTAGIOS: dict[str, str] = {
    "wordcount": "wordcount",
    "stream": "stream",
    "nosql": "nosql",
    "rdd": "rdd",
    "sql": "sql",
    "ml": "ml",
    "nlp": "nlp",
    "dw": "dw",
    "viz": "viz",
    "pipeline": "pipeline",
    "api": "api",
}

# Estágios que não gravam --output (sobem um serviço).
ESTAGIOS_SEM_SAIDA: frozenset[str] = frozenset({"api"})


class EstagioNaoImplementado(RuntimeError):
    """O estágio existe no contrato, mas o módulo ainda não foi escrito."""


def carregar(nome: str) -> Callable[..., None]:
    """Importa o módulo do estágio e devolve a sua função ``executar``.

    Levanta ``KeyError`` para nome desconhecido e ``EstagioNaoImplementado``
    quando o módulo do estágio ainda não existe.
    """
    modulo_nome = f"{__name__}.{ESTAGIOS[nome]}"
    try:
        modulo = importlib.import_module(modulo_nome)
    except ModuleNotFoundError as erro:
        # Só trata como "não implementado" se o módulo que falta é o do
        # próprio estágio; uma dependência ausente dentro dele é falha real.
        if erro.name == modulo_nome:
            raise EstagioNaoImplementado(
                f"estágio '{nome}' ainda não implementado"
            ) from erro
        raise
    executar = getattr(modulo, "executar", None)
    if not callable(executar):
        raise EstagioNaoImplementado(
            f"estágio '{nome}' não define a função executar()"
        )
    return executar
