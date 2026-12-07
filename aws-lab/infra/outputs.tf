# Sem ARN da role nem número da conta: os outputs aparecem no print do apply,
# e a evidência exige a conta mascarada.

output "bucket_name" {
  description = "Bucket do pipeline."
  value       = local.bucket
}

output "raw_uri" {
  description = "Destino do upload do dataset (aws s3 cp)."
  value       = "${local.s3}/raw/"
}

output "glue_job_name" {
  description = "Nome do Glue Job (aws glue start-job-run)."
  value       = aws_glue_job.etl.name
}

output "glue_database_name" {
  description = "Banco do Glue Data Catalog consultado no Athena."
  value       = aws_glue_catalog_database.mercadofacil.name
}

output "crawler_gold_name" {
  description = "Crawler da camada gold."
  value       = aws_glue_crawler.gold.name
}

output "crawler_silver_name" {
  description = "Crawler da silver de eventos e da cópia sem partição."
  value       = aws_glue_crawler.silver.name
}

output "athena_workgroup" {
  description = "Workgroup das consultas (primary se criar_workgroup = false)."
  value       = var.criar_workgroup ? aws_athena_workgroup.mercadofacil[0].name : "primary"
}

output "athena_results_uri" {
  description = "Local dos resultados do Athena."
  value       = "${local.s3}/athena-results/"
}
