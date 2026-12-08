# Catálogo, job e crawlers. Tudo usa a LabRole existente, por ARN: o Learner
# Lab não permite criar roles nem policies.

locals {
  s3      = "s3://${local.bucket}"
  excluir = ["**_SUCCESS", "**.crc", "**/_*"]
}

resource "aws_glue_catalog_database" "mercadofacil" {
  name        = var.nome_projeto
  description = "Tabelas da gold (crawler gold) e da silver de eventos (comparação no Athena)"
}

resource "aws_glue_job" "etl" {
  depends_on = [aws_s3_object.script_etl, terraform_data.script_cli]

  name        = "${var.nome_projeto}-etl"
  description = "raw -> silver + quarentena -> gold (aws-lab/job/etl_mercadofacil.py)"
  role_arn    = var.lab_role_arn

  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_workers
  timeout           = var.glue_timeout_minutos
  max_retries       = 0 # uma execução cara que falhou não se repete sozinha

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "${local.s3}/${local.script_key}"
  }

  # --copia-sem-particao NÃO é padrão: a cópia (silver regravada sem partição)
  # só serve à comparação no Athena e é passada só nessa execução
  # (aws-lab/scripts/executar_glue.sh --comparacao).
  default_arguments = {
    "--raw"                              = "${local.s3}/raw/"
    "--saida"                            = local.s3
    "--TempDir"                          = "${local.s3}/glue-temp/" # senão o Glue cria um bucket próprio
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
  }
}

# Crawler da gold (contrato): um alvo por tabela, para que cada pasta vire uma
# tabela com o nome dela (um alvo só em gold/ poderia agrupar as duas pastas
# numa tabela com partição falsa).
resource "aws_glue_crawler" "gold" {
  # O caminho do alvo vem de uma variável (sem referência à stack): sem este
  # depends_on, o crawler era criado em paralelo com o bucket, e o Glue
  # recusava o alvo (404). O esvaziador só existe depois do bucket.
  depends_on = [terraform_data.esvaziador]

  name          = "${var.nome_projeto}-gold"
  database_name = aws_glue_catalog_database.mercadofacil.name
  role          = var.lab_role_arn

  s3_target {
    path       = "${local.s3}/gold/receita_por_categoria/"
    exclusions = local.excluir
  }
  s3_target {
    path       = "${local.s3}/gold/receita_mensal_por_categoria/"
    exclusions = local.excluir
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DEPRECATE_IN_DATABASE"
  }
}

# Crawler da silver de eventos e da cópia sem partição: as duas organizações
# da mesma tabela comparadas no Athena (aws-lab/nuvem.md, seção 3).
resource "aws_glue_crawler" "silver" {
  # O caminho do alvo vem de uma variável (sem referência à stack): sem este
  # depends_on, o crawler era criado em paralelo com o bucket, e o Glue
  # recusava o alvo (404). O esvaziador só existe depois do bucket.
  depends_on = [terraform_data.esvaziador]

  name          = "${var.nome_projeto}-silver"
  database_name = aws_glue_catalog_database.mercadofacil.name
  role          = var.lab_role_arn

  s3_target {
    path       = "${local.s3}/silver/events/"
    exclusions = local.excluir
  }
  s3_target {
    path       = "${local.s3}/analise/events_sem_particao/"
    exclusions = local.excluir
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DEPRECATE_IN_DATABASE"
  }
}
