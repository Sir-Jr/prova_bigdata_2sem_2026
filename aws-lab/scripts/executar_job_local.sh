#!/usr/bin/env bash
# Execução local do job de ETL (trilha local da Decisão 8), na imagem da prova,
# sem rede e sem AWS. Rode da raiz do projeto, depois de `docker build -t mercadofacil .`:
#
#   aws-lab/scripts/executar_job_local.sh
#
# Passos, todos no container:
#   1. gera um volume reduzido com o gerar_dados.py (modo escala, seed 42);
#   2. injeta sujeira conhecida (sujar_dados.py) → raw sujo + manifesto;
#   3. roda o job sobre o volume limpo e o estágio sql sobre o mesmo volume;
#   4. roda o job sobre o raw sujo;
#   5. confere tudo (conferir_execucao_local.py) e grava o relatório.
#
# Variáveis: VOLUME (padrão 100000), SEED (42), TAXA de linhas sujas (0.01).
# Saída em aws-lab/data/reduzido/ (fora do git e da imagem); relatório em
# aws-lab/data/reduzido/relatorio_local.md.
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DADOS="${RAIZ}/aws-lab/data/reduzido"
mkdir -p "${DADOS}"

docker run --rm --network none \
  -e VOLUME="${VOLUME:-100000}" -e SEED="${SEED:-42}" -e TAXA="${TAXA:-0.01}" \
  -e DONO="$(id -u):$(id -g)" \
  -v "${RAIZ}:/repo:ro" -v "${DADOS}:/dados" -w /repo \
  "${IMAGEM:-mercadofacil}" bash -c '
set -euo pipefail
# O container roda como root (o Spark não roda com --user, ver DECISOES,
# Ambiente): no fim, os arquivos voltam para o dono do host, mesmo se falhar.
trap "chown -R \"\$DONO\" /dados" EXIT
rm -rf /dados/gerado /dados/raw /dados/lake /dados/lake_limpo /dados/sql_limpo.csv
inicio=$(date +%s)
python gerar_dados.py --modo escala --seed "$SEED" --volume "$VOLUME" --saida /dados/gerado
python aws-lab/scripts/sujar_dados.py --origem /dados/gerado --destino /dados/raw \
  --manifesto /dados/sujeira_esperada.json --taxa "$TAXA" --seed "$SEED" > /dev/null
python aws-lab/job/etl_mercadofacil.py --raw /dados/gerado --saida /dados/lake_limpo > /dev/null
./run.sh sql --input /dados/gerado --output /dados/sql_limpo.csv
t0=$(date +%s)
python aws-lab/job/etl_mercadofacil.py --raw /dados/raw --saida /dados/lake > /dev/null
t1=$(date +%s)
{
  echo "# Execução local do job de ETL"
  echo
  echo "Volume: $VOLUME eventos (gerar_dados.py --modo escala --seed $SEED), sujeira com taxa $TAXA."
  echo "Spark $(python -c "import pyspark; print(pyspark.__version__)"); job sobre o raw sujo em $((t1 - t0)) s; total $((t1 - inicio)) s."
  echo
  python aws-lab/scripts/conferir_execucao_local.py /dados
} > /dados/relatorio_local.md
cat /dados/relatorio_local.md
' 2> >(grep -E "^\[etl\]|^\[mercadofacil|Error|error|FALHOU|falharam" >&2)
