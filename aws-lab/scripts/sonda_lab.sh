#!/usr/bin/env bash
# Sonda de permissões do Learner Lab (≈1 min), ANTES do terraform apply.
# Testa cada chamada que a infra usa num bucket descartável e mostra
# PERMITIDO/NEGADO, para decidir as variáveis bucket_via, bucket_* e
# criar_workgroup. Não cria nada que fique: o bucket de teste é apagado.
#
# Uso: aws-lab/scripts/sonda_lab.sh <nome-de-bucket-descartavel>
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_credenciais

B="${1:?informe um nome de bucket descartável, ex.: mercadofacil-sonda-<RA>}"
testar() {  # testar <descrição> <comando...>
  local descricao="$1"; shift
  if saida=$("$@" 2>&1); then
    printf '%-58s PERMITIDO\n' "$descricao"
  else
    printf '%-58s NEGADO  (%s)\n' "$descricao" "$(echo "$saida" | tr '\n' ' ' | cut -c1-90)"
  fi
}

echo "sonda em $(agora); identidade: $(aws sts get-caller-identity --query 'Arn' --output text | sed -E 's/[0-9]{12}/************/')"
testar "s3:CreateBucket" aws s3api create-bucket --bucket "$B"
testar "s3:PutPublicAccessBlock" aws s3api put-public-access-block --bucket "$B" \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
testar "s3:PutEncryptionConfiguration (SSE-S3)" aws s3api put-bucket-encryption --bucket "$B" \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
testar "s3:PutBucketOwnershipControls" aws s3api put-bucket-ownership-controls --bucket "$B" \
  --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'
testar "s3:GetPublicAccessBlock (padrão em vigor?)" aws s3api get-public-access-block --bucket "$B"
testar "s3:GetEncryptionConfiguration" aws s3api get-bucket-encryption --bucket "$B"
testar "s3:GetBucketOwnershipControls" aws s3api get-bucket-ownership-controls --bucket "$B"
testar "s3:GetBucketAccelerateConfiguration (lida pelo aws_s3_bucket)" \
  aws s3api get-bucket-accelerate-configuration --bucket "$B"
testar "s3:PutObject" bash -c "echo sonda | aws s3 cp - s3://$B/sonda.txt"
testar "s3:GetObject (HeadObject, lido pelo aws_s3_object)" aws s3api head-object --bucket "$B" --key sonda.txt
testar "s3:GetObjectTagging (lido pelo aws_s3_object)" aws s3api get-object-tagging --bucket "$B" --key sonda.txt
testar "s3:DeleteObject" aws s3 rm "s3://$B/sonda.txt"
testar "s3:DeleteBucket" aws s3api delete-bucket --bucket "$B"
testar "cloudformation:ValidateTemplate" aws cloudformation validate-template \
  --template-body '{"Resources":{"B":{"Type":"AWS::S3::Bucket"}}}'
testar "cloudformation:ListStacks" aws cloudformation list-stacks --max-items 1
testar "glue:GetDatabases" aws glue get-databases --max-results 1
testar "glue:GetJobs" aws glue get-jobs --max-results 1
testar "athena:ListWorkGroups" aws athena list-work-groups --max-results 1
testar "logs:DescribeLogGroups (/aws-glue)" aws logs describe-log-groups --log-group-name-prefix /aws-glue
echo "NEGADO em GetObjectTagging → script_via = \"cli\"; em CreateBucket via stack → bucket_via = \"cli\"."
echo "Criação de stack, de workgroup e logs:DeleteLogGroup só se confirmam no apply e no encerramento."
