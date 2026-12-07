#!/usr/bin/env bash
# Roda os crawlers da gold e da silver, espera terminarem e lista as tabelas.
#
# Uso: aws-lab/scripts/executar_crawlers.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_credenciais

BANCO="$(saida_tf glue_database_name)"
CRAWLERS=("$(saida_tf crawler_gold_name)" "$(saida_tf crawler_silver_name)")
for c in "${CRAWLERS[@]}"; do
  aws glue start-crawler --name "$c"
  echo "$(agora): crawler ${c} iniciado"
done
for c in "${CRAWLERS[@]}"; do
  while [[ "$(aws glue get-crawler --name "$c" --query Crawler.State --output text)" != "READY" ]]; do
    sleep 15
  done
  aws glue get-crawler --name "$c" --output table --query \
    'Crawler.{Crawler:Name,Status:LastCrawl.Status,Inicio:LastCrawl.StartTime,Erro:LastCrawl.ErrorMessage}'
done
echo "$(agora): tabelas do banco ${BANCO}:"
aws glue get-tables --database-name "$BANCO" --output table --query \
  'TableList[].{Tabela:Name,Local:StorageDescriptor.Location,Particao:PartitionKeys[0].Name}'
