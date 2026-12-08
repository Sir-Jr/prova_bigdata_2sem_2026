#!/usr/bin/env bash
# Dispara o Glue Job, acompanha até terminar e mostra o que entra no custo.
# Os argumentos padrão (--raw, --saida) vêm do Terraform. Com --comparacao,
# esta execução também grava a silver sem partição em analise/ (comparação
# no Athena, aws-lab/nuvem.md §3); a escrita extra entra nas DPU-horas dela.
#
# Uso: aws-lab/scripts/executar_glue.sh [--comparacao]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_credenciais

JOB="$(saida_tf glue_job_name)"
BUCKET="$(saida_tf bucket_name)"
EXTRA=()
if [[ "${1:-}" == "--comparacao" ]]; then
  EXTRA=(--arguments "{\"--copia-sem-particao\":\"s3://${BUCKET}/analise/events_sem_particao/\"}")
elif [[ $# -gt 0 ]]; then
  echo "uso: $0 [--comparacao]" >&2; exit 2
fi
# GLUE_WORKERS=<n> muda o número de workers só nesta execução (medição de escala).
[[ -n "${GLUE_WORKERS:-}" ]] && EXTRA+=(--worker-type "${GLUE_WORKER_TYPE:-G.1X}" --number-of-workers "$GLUE_WORKERS")
RUN=$(aws glue start-job-run --job-name "$JOB" ${EXTRA[@]+"${EXTRA[@]}"} --query JobRunId --output text)
echo "$(agora): ${JOB} iniciado (${RUN})"

while true; do
  ESTADO=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query JobRun.JobRunState --output text)
  case "$ESTADO" in
    STARTING|RUNNING|STOPPING|WAITING) echo "$(agora): ${ESTADO}"; sleep 30 ;;
    *) break ;;
  esac
done

# Evidência 4 e insumo do custo: estado, tempo e capacidade.
aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --output table --query \
  'JobRun.{Estado:JobRunState,Inicio:StartedOn,Fim:CompletedOn,ExecucaoSegundos:ExecutionTime,Workers:NumberOfWorkers,Tipo:WorkerType,GlueVersion:GlueVersion,Erro:ErrorMessage}'
SEG=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query JobRun.ExecutionTime --output text)
N=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query JobRun.NumberOfWorkers --output text)
TIPO=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query JobRun.WorkerType --output text)
# DPU por worker: G.1X = 1, G.2X = 2, G.4X = 4, G.8X = 8 (documentação do Glue).
DPU=$(case "$TIPO" in G.1X) echo 1;; G.2X) echo 2;; G.4X) echo 4;; G.8X) echo 8;; *) echo "?";; esac)
python3 -c "import sys; s,n,d=float(sys.argv[1]),int(sys.argv[2]),sys.argv[3]; \
print(f'DPU-horas = {s:.0f} s × {n} workers × {d} DPU / 3600 = {s*n*float(d)/3600:.4f}' if d!='?' else 'DPU por worker desconhecido')" "$SEG" "$N" "$DPU"

echo "$(agora): métricas do job (_metricas):"
CHAVE=$(aws s3api list-objects-v2 --bucket "$BUCKET" --prefix _metricas/part- \
  --query 'Contents[0].Key' --output text)
[[ "$CHAVE" != "None" ]] && aws s3 cp "s3://${BUCKET}/${CHAVE}" - || echo "(sem _metricas)"
[[ "$ESTADO" == "SUCCEEDED" ]]
