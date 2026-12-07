"""Interface de linha de comando chamada pelo ``run.sh``.

Uso::

    ./run.sh <estagio> --input <entrada> --output <saida>
    ./run.sh api --input <diretorio> [--port <porta>]

Códigos de saída:

- ``0``: sucesso;
- ``1``: entrada inexistente, estágio não implementado ou falha de execução;
- ``2``: uso inválido (estágio desconhecido ou argumento faltando);
- ``130``: interrompido pelo usuário (Ctrl+C), nos estágios que gravam
  ``--output``. No ``api``, Ctrl+C e SIGTERM são o fim normal do serviço e
  terminam com ``0`` (ver ``estagios/api.py``).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from pathlib import Path

from mercadofacil import estagios

SUCESSO = 0
FALHA = 1
USO_INVALIDO = 2
INTERROMPIDO = 130

PORTA_PADRAO = 8000
PORTA_MAXIMA = 65535

log = logging.getLogger("mercadofacil")


class _Parser(argparse.ArgumentParser):
    """ArgumentParser com mensagens de erro em português e código 2."""

    def error(self, message: str) -> None:  # type: ignore[override]
        self.print_usage(sys.stderr)
        self.exit(USO_INVALIDO, f"erro: {message}\n")


def _porta(texto: str) -> int:
    """Tipo do ``--port``: inteiro de 0 a 65535 (fora disso, código 2)."""
    try:
        porta = int(texto)
    except ValueError:
        raise argparse.ArgumentTypeError(f"porta não é um inteiro: {texto!r}") from None
    if not 0 <= porta <= PORTA_MAXIMA:
        raise argparse.ArgumentTypeError(f"porta fora de 0..{PORTA_MAXIMA}: {porta}")
    return porta


def _criar_parser() -> argparse.ArgumentParser:
    parser = _Parser(
        prog="run.sh",
        description="Executa um estágio da solução MercadoFacil.",
    )
    parser.add_argument(
        "estagio",
        help="um destes: " + ", ".join(estagios.ESTAGIOS),
    )
    parser.add_argument(
        "--input", dest="entrada", required=True, type=Path,
        help="arquivo ou diretório de entrada",
    )
    parser.add_argument(
        "--output", dest="saida", type=Path,
        help="arquivo de saída (obrigatório, exceto no estágio api)",
    )
    parser.add_argument(
        "--port", dest="porta", type=_porta, default=PORTA_PADRAO,
        help=f"porta HTTP do estágio api, de 0 a {PORTA_MAXIMA} "
        f"(padrão {PORTA_PADRAO}; 0 = o sistema escolhe uma livre)",
    )
    return parser


def _configurar_log() -> None:
    # Bibliotecas (py4j, pyspark) só aparecem a partir de WARNING; o INFO
    # fica restrito aos logs da própria solução.
    logging.basicConfig(
        level=logging.WARNING,
        format="[%(name)s] %(levelname)s: %(message)s",
        stream=sys.stderr,
    )
    log.setLevel(logging.INFO)


def main(argv: Sequence[str] | None = None) -> int:
    """Interpreta os argumentos, executa o estágio e devolve o código de saída."""
    _configurar_log()
    parser = _criar_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as saida:
        return int(saida.code or 0)

    nome: str = args.estagio
    if nome not in estagios.ESTAGIOS:
        log.error(
            "estágio desconhecido: '%s'. Válidos: %s",
            nome, ", ".join(estagios.ESTAGIOS),
        )
        return USO_INVALIDO

    sem_saida = nome in estagios.ESTAGIOS_SEM_SAIDA
    if not sem_saida and args.saida is None:
        log.error("o estágio '%s' exige --output", nome)
        return USO_INVALIDO
    if sem_saida and args.saida is not None:
        log.warning("o estágio '%s' não grava --output; argumento ignorado", nome)

    entrada: Path = args.entrada
    if not entrada.exists():
        log.error("entrada inexistente: %s", entrada)
        return FALHA

    try:
        executar = estagios.carregar(nome)
        log.info("executando o estágio '%s' (entrada: %s)", nome, entrada)
        if sem_saida:
            executar(entrada, args.porta)
            return SUCESSO

        saida: Path = args.saida
        saida.parent.mkdir(parents=True, exist_ok=True)
        executar(entrada, saida)
        if not saida.is_file():
            log.error("o estágio '%s' terminou sem gravar o arquivo %s", nome, saida)
            return FALHA
        log.info("saída gravada em %s", saida)
        return SUCESSO
    except estagios.EstagioNaoImplementado as erro:
        log.error("%s", erro)
        return FALHA
    except KeyboardInterrupt:
        log.warning("interrompido pelo usuário")
        return INTERROMPIDO
    except Exception:  # noqa: BLE001 — qualquer falha vira código 1, com o traceback
        log.exception("falha ao executar o estágio '%s'", nome)
        return FALHA


if __name__ == "__main__":
    sys.exit(main())
