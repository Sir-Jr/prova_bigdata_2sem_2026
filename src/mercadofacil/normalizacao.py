"""Regras de normalização de campos compartilhadas pelos estágios.

Ficam num lugar só para que ``nosql`` (B5) e ``rdd`` (B6) apliquem a mesma
regra ao mesmo tipo de campo: um identificador inteiro e um preço.
"""

from __future__ import annotations

import math
import re
from typing import Any

_INTEIRO = re.compile(r"[+-]?\d+")
# Literal decimal: recusa o que o float() aceitaria a mais ("1_000", "nan", "inf").
_DECIMAL = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?")


class ValorInvalido(ValueError):
    """Um campo não pode ser normalizado."""


def normalizar_inteiro(valor: Any, campo: str) -> int:
    """``2000``, ``"2000"`` e ``2000.0`` viram ``2000``; o resto é inválido.

    ``bool`` é testado antes de ``int`` porque, em Python, ``True`` é um ``int``.
    O texto precisa ser um inteiro literal: ``"2000.0"`` é recusado.
    """
    if isinstance(valor, bool):
        raise ValorInvalido(f"{campo} booleano: {valor!r}")
    if isinstance(valor, int):
        return valor
    if isinstance(valor, float):
        if math.isfinite(valor) and valor.is_integer():
            return int(valor)
        raise ValorInvalido(f"{campo} não inteiro: {valor!r}")
    if isinstance(valor, str) and _INTEIRO.fullmatch(valor.strip()):
        return int(valor.strip())
    raise ValorInvalido(f"{campo} inválido: {valor!r}")


def normalizar_preco(valor: Any, campo: str = "price") -> float | None:
    """``100`` → ``100.0``, ``"99.90"`` → ``99.9``; ``None`` continua ``None``.

    Recusa booleanos, valores não finitos (NaN, infinito) e texto que não seja
    um literal decimal (ex.: ``"abc"``, ``"1_000"``, ``"nan"``).
    """
    if valor is None:
        return None
    if isinstance(valor, bool):
        raise ValorInvalido(f"{campo} booleano: {valor!r}")
    if isinstance(valor, (int, float)):
        numero = float(valor)
    elif isinstance(valor, str):
        if not _DECIMAL.fullmatch(valor.strip()):
            raise ValorInvalido(f"{campo} não numérico: {valor!r}")
        numero = float(valor.strip())
    else:
        raise ValorInvalido(f"{campo} inválido: {valor!r}")
    if not math.isfinite(numero):
        raise ValorInvalido(f"{campo} não finito: {valor!r}")
    return numero
