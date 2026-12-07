# ----------------------------------------------------------- o que muda por aluno
variable "lab_role_arn" {
  description = "ARN da LabRole do Learner Lab (AWS Details). Usada pelo Glue Job e pelos crawlers."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@_/-]+$", var.lab_role_arn))
    error_message = "lab_role_arn deve ser um ARN de role IAM: arn:aws:iam::<12 dígitos>:role/<nome>."
  }
}

variable "bucket_name" {
  description = "Nome do bucket (único no mundo). Sugestão: mercadofacil-<RA>-<sufixo>."
  type        = string

  # Regras de nome de bucket de uso geral do S3 (documentação consultada em
  # 2026-12-07: https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html).
  # A unicidade global só é verificada no apply.
  validation {
    condition     = length(var.bucket_name) >= 3 && length(var.bucket_name) <= 63
    error_message = "O nome do bucket deve ter de 3 a 63 caracteres."
  }
  validation {
    # Mais estrito que o S3: sem ponto, que quebra o certificado TLS no
    # endereço virtual-hosted e impede o Transfer Acceleration.
    condition     = can(regex("^[a-z0-9][a-z0-9-]*[a-z0-9]$", var.bucket_name))
    error_message = "Use só letras minúsculas, dígitos e hífen, começando e terminando com letra ou dígito (sem ponto)."
  }
  validation {
    condition     = !can(regex("^(xn--|sthree-|amzn-s3-demo-)", var.bucket_name))
    error_message = "O nome do bucket não pode começar com os prefixos reservados xn--, sthree- ou amzn-s3-demo-."
  }
  validation {
    # -an só é permitido no namespace regional da conta; aqui o bucket é global.
    # (.mrap também é reservado, mas o ponto já é recusado acima.)
    condition     = !can(regex("(-s3alias|--ol-s3|--x-s3|--table-s3|-an)$", var.bucket_name))
    error_message = "O nome do bucket não pode terminar com os sufixos reservados -s3alias, --ol-s3, .mrap, --x-s3, --table-s3 ou -an."
  }
}

variable "region" {
  description = "Região AWS. O enunciado exige us-east-1 (Learner Lab)."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.region == "us-east-1"
    error_message = "A prova exige a região us-east-1."
  }
}

# ----------------------------------------------- bucket: como criar (SCP do Lab)
variable "bucket_via" {
  description = "Como criar o bucket: cloudformation (padrão) ou cli (reserva: aws s3api por local-exec)."
  type        = string
  default     = "cloudformation"

  validation {
    condition     = contains(["cloudformation", "cli"], var.bucket_via)
    error_message = "bucket_via deve ser cloudformation ou cli."
  }
}

variable "script_via" {
  description = "Como enviar o script do job: terraform (aws_s3_object, padrão) ou cli (reserva, se a SCP negar s3:GetObjectTagging)."
  type        = string
  default     = "terraform"

  validation {
    condition     = contains(["terraform", "cli"], var.script_via)
    error_message = "script_via deve ser terraform ou cli."
  }
}

# Cada garantia de "privado" é uma chamada própria de API (e pode ser negada
# pela SCP). Desligar uma delas deixa o bucket com o padrão da AWS para ela;
# registrar em aws-lab/nuvem.md qual ficou desligada.
variable "bucket_bloquear_publico" {
  description = "Declara o Block Public Access (4 opções ligadas)."
  type        = bool
  default     = true
}

variable "bucket_criptografia" {
  description = "Declara a criptografia padrão SSE-S3 (AES256)."
  type        = bool
  default     = true
}

variable "bucket_ownership" {
  description = "Declara Object Ownership BucketOwnerEnforced (ACLs desligadas)."
  type        = bool
  default     = true
}

# ---------------------------------------------------------------- Glue e Athena
variable "nome_projeto" {
  description = "Prefixo dos nomes do job, dos crawlers, do banco e do workgroup."
  type        = string
  default     = "mercadofacil"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{2,30}$", var.nome_projeto))
    error_message = "nome_projeto: de 3 a 31 caracteres, minúsculas, dígitos e _, começando com letra."
  }
}

variable "glue_worker_type" {
  description = "Tipo de worker do Glue Job. O dimensionamento está em aws-lab/nuvem.md."
  type        = string
  default     = "G.1X"

  validation {
    condition     = contains(["G.1X", "G.2X", "G.4X", "G.8X"], var.glue_worker_type)
    error_message = "glue_worker_type deve ser G.1X, G.2X, G.4X ou G.8X."
  }
}

variable "glue_workers" {
  description = "Número de workers do Glue Job (mínimo 2 para jobs Spark)."
  type        = number
  default     = 2

  validation {
    condition     = var.glue_workers >= 2 && var.glue_workers == floor(var.glue_workers)
    error_message = "glue_workers deve ser um inteiro >= 2."
  }
}

variable "glue_timeout_minutos" {
  description = "Tempo máximo de uma execução do job, em minutos (trava de custo)."
  type        = number
  default     = 30

  validation {
    condition     = var.glue_timeout_minutos >= 1 && var.glue_timeout_minutos <= 2880
    error_message = "glue_timeout_minutos deve estar entre 1 e 2880."
  }
}

variable "criar_workgroup" {
  description = "Cria um workgroup do Athena próprio. Se o Lab negar, use false e o workgroup primary."
  type        = bool
  default     = true
}

variable "athena_limite_bytes" {
  description = "Máximo de bytes escaneados por consulta no workgroup (trava de custo; mínimo 10 MB)."
  type        = number
  default     = 10737418240 # 10 GiB

  validation {
    condition     = var.athena_limite_bytes >= 10485760
    error_message = "athena_limite_bytes deve ser >= 10485760 (10 MB)."
  }
}
