# Versões fixadas. O provider aws é exigido em 5.31.0 pelo enunciado.
# Terraform >= 1.4 por causa do terraform_data (esvaziador do bucket).
terraform {
  required_version = ">= 1.4.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "5.31.0"
    }
  }
}

# Sem default_tags de propósito: tags na stack do CloudFormation seriam
# propagadas ao bucket (s3:PutBucketTagging), mais uma chamada que a SCP do
# Learner Lab pode negar. Ver aws-lab/nuvem.md.
provider "aws" {
  region = var.region
}
