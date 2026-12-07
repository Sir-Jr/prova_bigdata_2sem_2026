# Funções comuns dos scripts da nuvem (use com: source aws-lab/scripts/comum.sh).
# Rodam no HOST: é o único lugar com as credenciais do Learner Lab.

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
INFRA="${RAIZ}/aws-lab/infra"
export AWS_DEFAULT_REGION="us-east-1"
export AWS_PAGER=""

# Credenciais: do ambiente, ou do aws-lab/.env (fora do git). Nunca exibidas.
carregar_credenciais() {
  if [[ -z "${AWS_ACCESS_KEY_ID:-}" && -f "${RAIZ}/aws-lab/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    . "${RAIZ}/aws-lab/.env"
    set +a
  fi
  if ! aws sts get-caller-identity --query Arn --output text >/dev/null 2>&1; then
    echo "credenciais ausentes ou expiradas: atualize aws-lab/.env (AWS Details do Learner Lab)" >&2
    exit 1
  fi
}

# Valor de um output do Terraform (exige terraform apply antes).
saida_tf() {
  terraform -chdir="${INFRA}" output -raw "$1"
}

agora() { date '+%Y-%m-%d %H:%M:%S %Z'; }
