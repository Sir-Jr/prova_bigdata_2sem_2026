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

# Conexão lenta: S3_PARALELO=2 limita as partes enviadas ao mesmo tempo (o
# padrão da CLI, 10, deu RequestTimeout com ~0,4 MiB/s de upload no B13). As
# opções de s3 só existem em arquivo de config: um temporário, só para esta
# execução (as credenciais continuam vindo do ~/.aws/credentials).
if [[ -n "${S3_PARALELO:-}" ]]; then
  CONFIG_TMP="$(mktemp)"
  trap 'rm -f "${CONFIG_TMP:?}"' EXIT
  printf '[default]\nregion = us-east-1\ns3 =\n  max_concurrent_requests = %s\n  multipart_chunksize = 16MB\n' \
    "${S3_PARALELO}" > "${CONFIG_TMP}"
  export AWS_CONFIG_FILE="${CONFIG_TMP}" AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=10
fi
DESTINO="$(saida_tf raw_uri)"
echo "$(agora): enviando ${ORIGEM} → ${DESTINO}"
aws s3 sync "${ORIGEM}" "${DESTINO}" --delete --only-show-errors
# Evidência 3: o volume no S3.
echo "$(agora): conteúdo de ${DESTINO}"
aws s3 ls "${DESTINO}" --recursive --summarize --human-readable
