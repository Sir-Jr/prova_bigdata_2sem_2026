# Funções comuns dos scripts da nuvem (use com: source aws-lab/scripts/comum.sh).
# Rodam no HOST: é o único lugar com as credenciais do Learner Lab.

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
INFRA="${RAIZ}/aws-lab/infra"
export AWS_DEFAULT_REGION="us-east-1"
export AWS_PAGER=""

# Mascara a conta (12 dígitos, e o ARN que o Terraform encurta para
# "us-east-1:033871...") e chaves de acesso. Use em toda saída que vira print.
mascarar() {
  sed -uE 's/[0-9]{12}/************/g; s/(us-east-1:)[0-9]{3,11}\.\.\./\1***.../g; s/(AKIA|ASIA)[A-Z0-9]{16}/********************/g'
}

# Credenciais: perfil [default] de ~/.aws/credentials (lido só pela AWS CLI e
# pelo Terraform), do ambiente ou do aws-lab/.env (fora do git). Nunca exibidas.
carregar_credenciais() {
  if [[ -z "${AWS_ACCESS_KEY_ID:-}" && -f "${RAIZ}/aws-lab/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    . "${RAIZ}/aws-lab/.env"
    set +a
  fi
  if ! aws sts get-caller-identity --query Arn --output text >/dev/null 2>&1; then
    echo "credenciais ausentes ou expiradas: atualize ~/.aws/credentials (AWS Details do Learner Lab)" >&2
    exit 1
  fi
  # O sts responde mesmo com as credenciais de uma sessão encerrada (política
  # voc-cancel-cred, B13): só uma chamada que depende de permissão prova que valem.
  if ! aws s3api list-buckets --query 'length(Buckets)' --output text >/dev/null 2>&1; then
    echo "credenciais de uma sessão encerrada: copie as novas (AWS Details → AWS CLI: Show)" >&2
    exit 1
  fi
}

# Valor de um output do Terraform (exige terraform apply antes).
saida_tf() {
  terraform -chdir="${INFRA}" output -raw "$1"
}

agora() { date '+%Y-%m-%d %H:%M:%S %Z'; }
