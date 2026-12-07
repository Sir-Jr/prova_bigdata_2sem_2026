#!/usr/bin/env bash
# Conferência do Terraform sem o Learner Lab: fmt, init e validate.
# O init precisa de rede (baixa o provider do registry), não de credenciais.
# O plan real precisa de credenciais: rode-o no Lab (aws-lab/nuvem.md).
#
# Uso: aws-lab/scripts/checar_terraform.sh
set -euo pipefail
INFRA="$(cd "$(dirname "${BASH_SOURCE[0]}")/../infra" && pwd)"
terraform version
terraform -chdir="${INFRA}" fmt -recursive -check -diff && echo "fmt: OK"
terraform -chdir="${INFRA}" init -input=false -no-color >/dev/null && echo "init: OK"
terraform -chdir="${INFRA}" validate -no-color
