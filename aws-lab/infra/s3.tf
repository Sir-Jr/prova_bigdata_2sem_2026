# Bucket S3 privado. O recurso nativo aws_s3_bucket é bloqueado por uma SCP do
# Learner Lab; a alternativa e a reserva estão justificadas em aws-lab/nuvem.md.
#
# - bucket_via = "cloudformation" (padrão): uma stack com AWS::S3::Bucket. O
#   Terraform guarda a stack no state; o destroy apaga a stack e o bucket.
# - bucket_via = "cli" (reserva): o AWS CLI cria e apaga o bucket por
#   local-exec; o state guarda só o terraform_data.
#
# Cada garantia de "privado" entra só se a variável estiver ligada: uma
# chamada negada pela SCP não derruba a criação do bucket.

locals {
  bucket = var.bucket_name

  propriedades_privado = merge(
    var.bucket_bloquear_publico ? {
      PublicAccessBlockConfiguration = {
        BlockPublicAcls       = true
        BlockPublicPolicy     = true
        IgnorePublicAcls      = true
        RestrictPublicBuckets = true
      }
    } : {},
    var.bucket_criptografia ? {
      BucketEncryption = {
        ServerSideEncryptionConfiguration = [
          { ServerSideEncryptionByDefault = { SSEAlgorithm = "AES256" } }
        ]
      }
    } : {},
    var.bucket_ownership ? {
      OwnershipControls = { Rules = [{ ObjectOwnership = "BucketOwnerEnforced" }] }
    } : {},
  )

  # Sem versionamento de propósito: com versões, o esvaziamento deixaria
  # versões antigas e marcadores de exclusão, e o bucket não sairia no destroy.
  template_bucket = jsonencode({
    AWSTemplateFormatVersion = "2010-09-09"
    Description              = "Bucket privado do pipeline MercadoFacil (gerenciado pelo Terraform)"
    Resources = {
      Bucket = {
        Type           = "AWS::S3::Bucket"
        DeletionPolicy = "Delete"
        Properties     = merge({ BucketName = local.bucket }, local.propriedades_privado)
      }
    }
    Outputs = {
      BucketName = { Value = { Ref = "Bucket" } }
    }
  })

  # Comandos da reserva por CLI, com as mesmas garantias opcionais.
  comandos_privado_cli = join(" && ", compact([
    var.bucket_bloquear_publico ? "aws s3api put-public-access-block --bucket ${local.bucket} --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true" : "",
    var.bucket_criptografia ? "aws s3api put-bucket-encryption --bucket ${local.bucket} --server-side-encryption-configuration '{\"Rules\":[{\"ApplyServerSideEncryptionByDefault\":{\"SSEAlgorithm\":\"AES256\"}}]}'" : "",
    var.bucket_ownership ? "aws s3api put-bucket-ownership-controls --bucket ${local.bucket} --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'" : "",
  ]))
}

resource "aws_cloudformation_stack" "bucket" {
  count = var.bucket_via == "cloudformation" ? 1 : 0

  name          = "${var.nome_projeto}-bucket"
  template_body = local.template_bucket
  on_failure    = "DELETE" # criação que falha não deixa stack pela metade
}

resource "terraform_data" "bucket_cli" {
  count = var.bucket_via == "cli" ? 1 : 0

  input            = local.bucket
  triggers_replace = [local.bucket, local.comandos_privado_cli]

  provisioner "local-exec" {
    interpreter = ["bash", "-c"]
    command     = "set -euo pipefail; aws s3api create-bucket --bucket ${local.bucket} --region ${var.region} >/dev/null${local.comandos_privado_cli == "" ? "" : " && ${local.comandos_privado_cli}"}"
  }

  # rb --force apaga os objetos e o bucket.
  provisioner "local-exec" {
    when        = destroy
    interpreter = ["bash", "-c"]
    command     = "if aws s3api head-bucket --bucket ${self.input} 2>/dev/null; then aws s3 rb s3://${self.input} --force --only-show-errors; fi"
  }
}

# Esvaziador: o job, o upload do raw e o Athena gravam objetos que o Terraform
# não conhece, e um bucket com conteúdo não é apagado. Como depende do bucket,
# o Terraform o destrói ANTES do bucket, e o provisioner esvazia o bucket.
# triggers_replace: se o nome do bucket mudar, o recurso é substituído e o
# esvaziamento roda no bucket antigo (o provisioner de destroy só lê self).
resource "terraform_data" "esvaziador" {
  input            = local.bucket
  triggers_replace = [local.bucket]

  depends_on = [aws_cloudformation_stack.bucket, terraform_data.bucket_cli]

  provisioner "local-exec" {
    when        = destroy
    interpreter = ["bash", "-c"]
    command     = "if aws s3api head-bucket --bucket ${self.input} 2>/dev/null; then aws s3 rm s3://${self.input} --recursive --only-show-errors; fi"
  }
}

# O script do job vai para scripts/, de onde o Glue o lê (script_location).
# etag = MD5 do arquivo: um script alterado gera um novo upload no apply.
resource "aws_s3_object" "script_etl" {
  bucket = local.bucket
  key    = "scripts/etl_mercadofacil.py"
  source = "${path.module}/../job/etl_mercadofacil.py"
  etag   = filemd5("${path.module}/../job/etl_mercadofacil.py")

  # Depende do esvaziador: no destroy, este objeto sai primeiro, e o
  # esvaziador limpa o resto do bucket depois.
  depends_on = [terraform_data.esvaziador]
}
