#!/usr/bin/env bash
# Sonda de permissões do Learner Lab (≈1 min), ANTES do terraform apply.
# Testa, num bucket descartável, cada chamada que a infra usa e as leituras
# que o recurso aws_s3_bucket (provider 5.31.0, resourceBucketRead) faz depois
# de criar o bucket. NEGADO = AccessDenied/UnauthorizedOperation (SCP ou
# IAM); outro erro (ex.: NoSuchTagSet, bucket sem a configuração) não é
# negação. O bucket de teste é apagado no fim.
#
# Uso: aws-lab/scripts/sonda_lab.sh <nome-de-bucket-descartavel>
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_credenciais

B="${1:?informe um nome de bucket descartável, ex.: mercadofacil-sonda-<RA>}"
NEGADOS=()
testar() {  # testar <descrição> <comando...>
  local descricao="$1"; shift
  local saida
  if saida=$("$@" 2>&1); then
    printf '%-62s PERMITIDO\n' "$descricao"
  elif grep -qE 'AccessDenied|UnauthorizedOperation|not authorized|explicit deny' <<<"$saida"; then
    printf '%-62s NEGADO  (%s)\n' "$descricao" "$(tr '\n' ' ' <<<"$saida" | cut -c1-110)"
    NEGADOS+=("$descricao")
  else
    printf '%-62s PERMITIDO, com erro não de permissão (%s)\n' "$descricao" \
      "$(grep -oE '\(([A-Za-z]+)\)' <<<"$saida" | head -1)"
  fi
}

echo "sonda em $(agora); identidade: $(aws sts get-caller-identity --query 'Arn' --output text)"
echo "== chamadas que a infra faz"
testar "s3:CreateBucket" aws s3api create-bucket --bucket "$B"
testar "s3:PutPublicAccessBlock" aws s3api put-public-access-block --bucket "$B" \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
testar "s3:PutEncryptionConfiguration (SSE-S3)" aws s3api put-bucket-encryption --bucket "$B" \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
testar "s3:PutBucketOwnershipControls" aws s3api put-bucket-ownership-controls --bucket "$B" \
  --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'
testar "s3:PutObject" bash -c "echo sonda | aws s3 cp - s3://$B/sonda.txt"
testar "s3:GetObject/HeadObject (aws_s3_object)" aws s3api head-object --bucket "$B" --key sonda.txt
testar "s3:GetObjectTagging (aws_s3_object)" aws s3api get-object-tagging --bucket "$B" --key sonda.txt
testar "s3:ListBucket" aws s3api list-objects-v2 --bucket "$B" --max-items 1
echo "== leituras do aws_s3_bucket (resourceBucketRead, provider 5.31.0)"
testar "s3:ListBucket (HeadBucket)" aws s3api head-bucket --bucket "$B"
testar "s3:GetBucketPolicy" aws s3api get-bucket-policy --bucket "$B"
testar "s3:GetBucketAcl" aws s3api get-bucket-acl --bucket "$B"
testar "s3:GetBucketCORS" aws s3api get-bucket-cors --bucket "$B"
testar "s3:GetBucketWebsite" aws s3api get-bucket-website --bucket "$B"
testar "s3:GetBucketVersioning" aws s3api get-bucket-versioning --bucket "$B"
testar "s3:GetAccelerateConfiguration" aws s3api get-bucket-accelerate-configuration --bucket "$B"
testar "s3:GetBucketRequestPayment" aws s3api get-bucket-request-payment --bucket "$B"
testar "s3:GetBucketLogging" aws s3api get-bucket-logging --bucket "$B"
testar "s3:GetLifecycleConfiguration" aws s3api get-bucket-lifecycle-configuration --bucket "$B"
testar "s3:GetReplicationConfiguration" aws s3api get-bucket-replication --bucket "$B"
testar "s3:GetEncryptionConfiguration" aws s3api get-bucket-encryption --bucket "$B"
testar "s3:GetBucketObjectLockConfiguration" aws s3api get-object-lock-configuration --bucket "$B"
testar "s3:GetBucketLocation" aws s3api get-bucket-location --bucket "$B"
testar "s3:GetBucketTagging" aws s3api get-bucket-tagging --bucket "$B"
echo "== limpeza e demais serviços"
testar "s3:DeleteObject" aws s3 rm "s3://$B/sonda.txt"
testar "s3:DeleteBucket" aws s3api delete-bucket --bucket "$B"
testar "cloudformation:ValidateTemplate" aws cloudformation validate-template \
  --template-body '{"Resources":{"B":{"Type":"AWS::S3::Bucket"}}}'
testar "cloudformation:ListStacks" aws cloudformation list-stacks --max-items 1
testar "glue:GetDatabases" aws glue get-databases --max-results 1
testar "glue:GetJobs" aws glue get-jobs --max-results 1
testar "athena:ListWorkGroups" aws athena list-work-groups --max-results 1
testar "logs:DescribeLogGroups (/aws-glue)" aws logs describe-log-groups --log-group-name-prefix /aws-glue
if aws s3api head-bucket --bucket "$B" 2>/dev/null; then
  echo "ATENÇÃO: o bucket $B ficou; apague com: aws s3 rb s3://$B --force"
fi
echo "== negados: ${#NEGADOS[@]}"
[[ ${#NEGADOS[@]} -gt 0 ]] && printf '  - %s\n' "${NEGADOS[@]}"
echo "Leitura: NEGADO em GetObjectTagging → script_via=\"cli\"; numa Put* de garantia → desligar a variável;"
echo "em CreateBucket → nem a stack nem a reserva funcionam. Criação da stack e do workgroup só se confirmam no apply."
