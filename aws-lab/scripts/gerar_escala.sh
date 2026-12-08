#!/usr/bin/env bash
# Gera o dataset em escala (todos os formatos, seed 42, volume padrão do
# gerador) em aws-lab/data/escala, sem alteração: é o que vai para raw/.
# Roda no container da prova, sem rede. Rode da raiz, depois do docker build.
#
# Uso: aws-lab/scripts/gerar_escala.sh [volume]   (sem volume: o padrão de escala)
set -euo pipefail
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DESTINO="${RAIZ}/aws-lab/data/escala"
mkdir -p "${DESTINO:?}"
VOLUME_ARG=()
[[ $# -ge 1 ]] && VOLUME_ARG=(--volume "$1")
docker run --rm --network none --user "$(id -u):$(id -g)" \
  -v "${RAIZ}/gerar_dados.py:/app/gerar_dados.py:ro" -v "${DESTINO}:/dados" -w /app \
  mercadofacil python gerar_dados.py --modo escala --seed 42 --saida /dados ${VOLUME_ARG[@]+"${VOLUME_ARG[@]}"}
ls -la "${DESTINO}"
