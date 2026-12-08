#!/usr/bin/env bash
# Validação final num clone limpo do repositório (B14).
#
# Roda no HOST, na raiz de um clone novo (git clone <fork> && cd <pasta>), e
# confere o que a correção usa: a imagem construída do zero, os 11 estágios
# pelo run.sh sobre data/amostra/ (código de saída de cada um), a suíte de
# testes, o Terraform (fmt e validate, com o lock file versionado), as
# referências imutáveis e o desenho de arquitetura.
#
# Uso: scripts/validar_clone.sh            (build sem cache, ~20 min)
#      CACHE=1 scripts/validar_clone.sh    (reaproveita o cache do Docker)
# Sai com código 0 só se todas as verificações obrigatórias passarem.
set -uo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ" || exit 1
IMAGEM="${IMAGEM:-mercadofacil}"
FALHAS=()

etapa() { printf '\n== %s (%s)\n' "$1" "$(date '+%H:%M:%S')"; }
falhou() { FALHAS+=("$1"); echo "FALHOU: $1"; }

etapa "1. Clone sem segredos nem estado"
for padrao in 'aws-lab/.env' 'aws-lab/infra/terraform.tfvars' 'aws-lab/infra/terraform.tfstate'; do
  [[ -e "$padrao" ]] && falhou "arquivo que não deveria estar no clone: $padrao"
done
echo "ok"

etapa "2. Referências imutáveis (data/amostra/, gerar_dados.py)"
sha256sum -c scripts/referencias.sha256 || falhou "referências alteradas"

etapa "3. Build da imagem ${IMAGEM}"
OPCOES=(--no-cache)
[[ -n "${CACHE:-}" ]] && OPCOES=()
docker build -q ${OPCOES[@]+"${OPCOES[@]}"} -t "$IMAGEM" . >/dev/null || { falhou "docker build"; printf '%s\n' "${FALHAS[@]}"; exit 1; }
echo "ok"

etapa "4. Os 11 estágios pelo run.sh sobre data/amostra/"
SAIDA="$(mktemp -d)"
# Os estágios Spark rodam como root (DECISOES, "Ambiente"): a limpeza também.
trap 'docker run --rm -v "${SAIDA:?}:/out" "$IMAGEM" bash -c "rm -rf /out/*" >/dev/null 2>&1; rmdir "${SAIDA:?}"' EXIT
rodar() {  # estagio entrada saida
  docker run --rm --network none -v "${SAIDA}:/out" "$IMAGEM" \
    ./run.sh "$1" --input "$2" --output "/out/$3" >/dev/null 2>&1
  local codigo=$?
  if [[ $codigo -eq 0 && -s "${SAIDA}/$3" ]]; then
    printf '  %-9s código 0  %s\n' "$1" "$3"
  else
    printf '  %-9s código %s\n' "$1" "$codigo"; falhou "estágio $1"
  fi
}
rodar wordcount data/amostra/titles.txt        wordcount.csv
rodar stream    data/amostra/events.jsonl      event_counts.csv
rodar nosql     data/amostra/products.json     catalog_query.json
rodar rdd       data/amostra/events.jsonl      revenue_by_user.csv
rodar sql       data/amostra                   revenue_by_category.csv
rodar dw        /out/revenue_by_category.csv   top_categories.csv
rodar viz       /out/top_categories.csv        dashboard_dataset.csv
rodar ml        data/amostra/features.parquet  ml_metrics.json
rodar nlp       data/amostra/reviews.jsonl     sentiment.csv
rodar pipeline  data/amostra                   pipeline_summary.json
# api: sobe sobre as 4 saídas, responde /health e encerra limpo com SIGTERM.
docker run --rm --network none -v "${SAIDA}:/entrada:ro" "$IMAGEM" bash -c '
  ./run.sh api --input /entrada --port 8000 2>/dev/null & pid=$!
  python3 - <<PY || exit 9
import time, urllib.request
for _ in range(300):
    try:
        assert urllib.request.urlopen("http://127.0.0.1:8000/health", timeout=1).status == 200
        break
    except Exception:
        time.sleep(0.1)
else:
    raise SystemExit(1)
PY
  kill -TERM $pid; wait $pid' >/dev/null 2>&1
codigo=$?
if [[ $codigo -eq 0 ]]; then printf '  %-9s /health 200, SIGTERM → código 0\n' api
else printf '  %-9s código %s\n' api "$codigo"; falhou "estágio api"; fi

etapa "5. Suíte de testes na imagem (sem rede)"
docker run --rm --network none "$IMAGEM" python -m pytest -q -p no:cacheprovider 2>&1 | tail -1
[[ ${PIPESTATUS[0]} -eq 0 ]] || falhou "suíte de testes"

etapa "6. Terraform: fmt, init e validate (o init precisa de rede)"
if command -v terraform >/dev/null; then
  aws-lab/scripts/checar_terraform.sh || falhou "terraform"
else
  echo "terraform não instalado no host: etapa pulada"
fi

etapa "7. Desenho: o PNG é o render do .dot (aviso, não falha)"
if command -v dot >/dev/null; then
  if dot -Tpng docs/img/arquitetura.dot | cmp -s - docs/img/arquitetura.png; then
    echo "ok ($(dot -V 2>&1))"
  else
    echo "AVISO: o render difere do PNG versionado (o .dot mudou, ou a versão do Graphviz não é a 14.1.2)"
  fi
else
  echo "graphviz não instalado: etapa pulada"
fi

etapa "Resultado"
if [[ ${#FALHAS[@]} -eq 0 ]]; then
  echo "TUDO OK"
else
  printf 'falhas:\n'; printf '  - %s\n' "${FALHAS[@]}"; exit 1
fi
