#!/usr/bin/env bash
# Fim de cada sessão de trabalho: destroy, conferência e grupos de log do Glue.
#
# Uso: aws-lab/scripts/encerrar_sessao.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_credenciais

BUCKET="$(saida_tf bucket_name 2>/dev/null || true)"
BANCO="$(saida_tf glue_database_name 2>/dev/null || true)"

# O esvaziador (terraform_data) esvazia o bucket antes de a stack apagá-lo.
# A confirmação é pedida aqui, e não pelo Terraform, para a saída passar pela
# máscara (o prompt do Terraform não termina em quebra de linha). Evidência 6.
read -r -p "destruir toda a infraestrutura (bucket e dados incluídos)? digite sim: " CONFIRMA
[[ "$CONFIRMA" == "sim" ]] || { echo "cancelado"; exit 1; }
date
terraform -chdir="${INFRA}" destroy -auto-approve -no-color 2>&1 | mascarar

echo "$(agora): conferência do que sobrou"
if [[ -n "$BUCKET" ]] && aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  echo "ATENÇÃO: o bucket ${BUCKET} ainda existe"
else
  echo "bucket ${BUCKET:-?}: removido"
fi
if [[ -n "$BANCO" ]] && aws glue get-database --name "$BANCO" >/dev/null 2>&1; then
  echo "ATENÇÃO: o banco ${BANCO} ainda existe"
else
  echo "banco ${BANCO:-?}: removido (com as tabelas dos crawlers)"
fi
echo "state: $(terraform -chdir="${INFRA}" state list | wc -l) recursos restantes"
if aws cloudformation describe-stacks --stack-name mercadofacil-bucket >/dev/null 2>&1; then
  echo "ATENÇÃO: a stack mercadofacil-bucket ainda existe"
else
  echo "stack mercadofacil-bucket: removida"
fi
if aws athena get-work-group --work-group mercadofacil >/dev/null 2>&1; then
  echo "ATENÇÃO: o workgroup mercadofacil ainda existe"
else
  echo "workgroup mercadofacil: removido"
fi
SOBRAS=$(aws s3api list-buckets --query 'Buckets[?starts_with(Name, `mercadofacil`) || starts_with(Name, `aws-glue-assets`)].Name' --output text)
echo "buckets mercadofacil*/aws-glue-assets* restantes: ${SOBRAS:-nenhum}"

# Os grupos de log do Glue são criados pelo serviço, fora do state, e têm
# retenção infinita por padrão. No Lab, só este projeto os usa.
GRUPOS=$(aws logs describe-log-groups --log-group-name-prefix /aws-glue \
  --query 'logGroups[].logGroupName' --output text)
if [[ -n "$GRUPOS" ]]; then
  echo "grupos de log do Glue: ${GRUPOS}"
  read -r -p "apagar esses grupos de log? [s/N] " RESPOSTA
  if [[ "$RESPOSTA" == "s" ]]; then
    for g in $GRUPOS; do aws logs delete-log-group --log-group-name "$g" && echo "apagado: $g"; done
  fi
fi
