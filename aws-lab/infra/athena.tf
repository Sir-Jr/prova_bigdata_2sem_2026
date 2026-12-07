# Workgroup do Athena: resultados forçados em athena-results/ do mesmo bucket
# (esvaziado no destroy), criptografados, e um limite de bytes por consulta
# como trava de custo. force_destroy apaga o workgroup mesmo com histórico.
# Se o Lab negar athena:CreateWorkGroup: criar_workgroup = false e o workgroup
# primary, com --result-configuration nos scripts.
resource "aws_athena_workgroup" "mercadofacil" {
  count = var.criar_workgroup ? 1 : 0

  name          = var.nome_projeto
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    bytes_scanned_cutoff_per_query     = var.athena_limite_bytes

    result_configuration {
      output_location = "${local.s3}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  depends_on = [terraform_data.esvaziador]
}
