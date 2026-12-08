#!/usr/bin/env bash
# Roda um comando, mascara o número da conta (12 dígitos) e chaves de acesso e
# grava a saída em aws-lab/data/sessao_b13/<nome>.txt (fora do git), além de
# mostrá-la. O número nunca chega à tela nem ao arquivo.
#
# Uso: aws-lab/scripts/registrar.sh <nome> <comando> [argumentos...]
set -uo pipefail
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
NOME="${1:?informe o nome do registro}"; shift
DESTINO="${RAIZ}/aws-lab/data/sessao_b13"
mkdir -p "${DESTINO}"
CODIGO_ARQ="$(mktemp)"
trap 'rm -f "${CODIGO_ARQ}"' EXIT
{
  echo "\$ $* # $(date '+%Y-%m-%d %H:%M:%S %Z')"
  "$@" 2>&1
  c=$?
  echo "$c" > "${CODIGO_ARQ}"
  echo "# código de saída: $c"
} | sed -uE 's/[0-9]{12}/************/g; s/(us-east-1:)[0-9]{3,11}\.\.\./\1***.../g; s/(AKIA|ASIA)[A-Z0-9]{16}/********************/g' \
  | tee -a "${DESTINO}/${NOME}.txt"
exit "$(cat "${CODIGO_ARQ}")"
