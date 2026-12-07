#!/usr/bin/env bash
# Envia um diretório de dados para s3://<bucket>/raw/, sem alteração.
# sync --delete: o raw passa a ter exatamente os arquivos do diretório (o
# reduzido e a escala usam o mesmo prefixo, um de cada vez).
#
# Uso: aws-lab/scripts/enviar_raw.sh <diretório>   (ex.: aws-lab/data/escala)
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_credenciais

ORIGEM="${1:?informe o diretório com os arquivos do dataset}"
DESTINO="$(saida_tf raw_uri)"
echo "$(agora): enviando ${ORIGEM} → ${DESTINO}"
aws s3 sync "${ORIGEM}" "${DESTINO}" --delete --only-show-errors
# Evidência 3: o volume no S3.
echo "$(agora): conteúdo de ${DESTINO}"
aws s3 ls "${DESTINO}" --recursive --summarize --human-readable
