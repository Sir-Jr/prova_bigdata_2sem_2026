#!/usr/bin/env bash
# Interface única de execução da prova (README, seção 3).
#   ./run.sh <estagio> --input <entrada> --output <saida>
#   ./run.sh api --input <diretorio> [--port <porta>]
# Funciona a partir de qualquer diretório: localiza a raiz pelo próprio script.
# O "exec" repassa o código de saída e os sinais (Ctrl+C no estágio api).
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PYTHONPATH="${RAIZ}/src${PYTHONPATH:+:${PYTHONPATH}}"

exec "${PYTHON:-python3}" -m mercadofacil.cli "$@"
