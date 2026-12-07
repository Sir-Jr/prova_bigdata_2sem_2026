"""Utilitários de saída comuns a todos os estágios.

Regras gerais do enunciado (README, seção 3):

- CSV em UTF-8, separador ``,``, com cabeçalho, quebra de linha ``\\n`` e sem
  coluna de índice;
- valores monetários e percentuais com exatamente 2 casas (``f"{x:.2f}"``);
- JSON em UTF-8 com chaves ordenadas;
- ``--output`` é **um único arquivo** com o nome pedido.

A gravação é atômica: escreve um arquivo temporário no mesmo diretório e o
renomeia no fim. Se o estágio falhar no meio, não sobra saída parcial.
"""

from __future__ import annotations

import csv
import json
import os
import tempfile
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import IO, Any

# rw-r--r--: o dono grava; qualquer usuário lê o arquivo de saída.
PERMISSAO_SAIDA = 0o644


def formatar_2casas(valor: float) -> str:
    """Formata um número com exatamente 2 casas decimais, como pede o enunciado.

    Converte para ``float`` antes, para que ``Decimal`` e ``int`` sigam a
    mesma regra de arredondamento do ``f"{x:.2f}"`` sobre ``float``.
    """
    return f"{float(valor):.2f}"


@contextmanager
def _arquivo_atomico(caminho: Path) -> Iterator[IO[str]]:
    """Abre um temporário no diretório de destino e o renomeia ao final."""
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    descritor, temporario = tempfile.mkstemp(
        prefix=f".{caminho.name}.", suffix=".tmp", dir=caminho.parent
    )
    try:
        with os.fdopen(descritor, "w", encoding="utf-8", newline="") as arquivo:
            yield arquivo
        # mkstemp cria o arquivo com 0600; a saída precisa ser legível por
        # outros usuários (a correção pode ler com um usuário diferente).
        os.chmod(temporario, PERMISSAO_SAIDA)
        os.replace(temporario, caminho)
    except BaseException:
        Path(temporario).unlink(missing_ok=True)
        raise


def escrever_csv(
    caminho: Path,
    cabecalho: Sequence[str],
    linhas: Iterable[Sequence[Any]],
) -> int:
    """Grava um CSV no formato do enunciado e devolve o número de linhas de dados.

    Os valores são gravados como recebidos: quem chama formata números com
    :func:`formatar_2casas` quando o contrato exigir.
    """
    total = 0
    with _arquivo_atomico(caminho) as arquivo:
        escritor = csv.writer(arquivo, lineterminator="\n")
        escritor.writerow(cabecalho)
        for linha in linhas:
            if len(linha) != len(cabecalho):
                raise ValueError(
                    f"linha com {len(linha)} colunas; o cabeçalho tem "
                    f"{len(cabecalho)}: {linha!r}"
                )
            escritor.writerow(linha)
            total += 1
    return total


def serializar_json(dados: Any) -> str:
    """Texto JSON do projeto: chaves ordenadas, UTF-8 sem escapes, sem NaN.

    Usado pelo :func:`escrever_json` e pelas respostas da API, para que o
    mesmo dado saia com os mesmos bytes nos dois lugares.
    """
    return json.dumps(
        dados, sort_keys=True, ensure_ascii=False, indent=2, allow_nan=False
    ) + "\n"


def escrever_json(caminho: Path, dados: Any) -> None:
    """Grava JSON em UTF-8 com chaves ordenadas (e recusa NaN/Infinity)."""
    texto = serializar_json(dados)
    with _arquivo_atomico(caminho) as arquivo:
        arquivo.write(texto)
