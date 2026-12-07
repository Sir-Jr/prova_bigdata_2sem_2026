# Nuvem (AWS Learner Lab): reprodução, custo, organização física e IAM

> Estado: infraestrutura e roteiro escritos e conferidos **sem AWS** (B12:
> `terraform fmt -check`, `init`, `validate` e um plan de fumaça com
> credenciais falsas). Os números marcados com **[B13]** só existem depois da
> execução no Learner Lab e não foram estimados de cabeça: ficam em branco até
> lá.

Arquivos: `aws-lab/infra/` (Terraform), `aws-lab/job/etl_mercadofacil.py`
(job), `aws-lab/scripts/` (execução e consultas), `aws-lab/REGRAS_SILVER.md`
(regras da silver e execução local), `aws-lab/evidencias/` (prints).

---

## 1. Reprodução

Todos os comandos rodam **da raiz do repositório**. Os passos 1 a 3 não usam
AWS; os passos 4 em diante rodam no host, com as credenciais do Learner Lab.

**Pré-requisitos no host:** Docker, Terraform ≥ 1.4 (testado com 1.16.0),
AWS CLI v2 (testado com 2.35.10), Python 3.10+ e bash.

### 1.1 Sem AWS: imagem, execução local e Terraform

```bash
# 1. imagem da prova
docker build -t mercadofacil .

# 2. execução local do job (volume reduzido com sujeira injetada, ~1 min):
#    gera aws-lab/data/reduzido/{raw,lake,...} e confere tudo (12 [OK]).
#    Detalhes em aws-lab/REGRAS_SILVER.md, seção "Execução local".
aws-lab/scripts/executar_job_local.sh

# 3. Terraform sem credenciais: fmt, init (baixa o provider) e validate
aws-lab/scripts/checar_terraform.sh
```

### 1.2 Sessão do Learner Lab

```bash
# 4. credenciais: AWS Details → Show → copie para aws-lab/.env (fora do git):
#    AWS_ACCESS_KEY_ID=...  AWS_SECRET_ACCESS_KEY=...  AWS_SESSION_TOKEN=...
#    Os scripts carregam o arquivo sem exibi-lo. Para o terraform e o aws
#    direto, carregue no shell:
set -a; . aws-lab/.env; set +a
export AWS_DEFAULT_REGION=us-east-1
date; aws sts get-caller-identity          # evidência 1 (mascarar a conta)

# 5. sonda de permissões (≈1 min, bucket descartável, apagado no fim)
aws-lab/scripts/sonda_lab.sh mercadofacil-sonda-<RA>
#    NEGADO em PutPublicAccessBlock / PutEncryptionConfiguration /
#    PutBucketOwnershipControls → desligue a variável correspondente
#    (bucket_bloquear_publico / bucket_criptografia / bucket_ownership);
#    NEGADO em GetObjectTagging → script_via = "cli".

# 6. variáveis: copie o exemplo e troque o ARN da LabRole e o nome do bucket
cp aws-lab/infra/terraform.tfvars.example aws-lab/infra/terraform.tfvars
#    ARN: aws iam get-role --role-name LabRole --query Role.Arn --output text
#    (ou AWS Details). O terraform.tfvars é ignorado pelo git.

# 7. infraestrutura
terraform -chdir=aws-lab/infra init
terraform -chdir=aws-lab/infra plan -out=tfplan
terraform -chdir=aws-lab/infra apply tfplan   # evidência 2
terraform -chdir=aws-lab/infra output

# 8. primeira execução: volume reduzido e sujo (do passo 2)
aws-lab/scripts/enviar_raw.sh aws-lab/data/reduzido/raw
aws-lab/scripts/executar_glue.sh             # SUCCEEDED + DPU-horas + _metricas
aws-lab/scripts/executar_crawlers.sh         # tabelas gold e silver
python3 aws-lab/scripts/athena.py consulta aws-lab/scripts/athena/gold_receita_por_categoria.sql

# 9. volume completo: gerar a escala (todos os formatos, seed 42) e enviar
aws-lab/scripts/gerar_escala.sh              # aws-lab/data/escala, ~1 GB
aws-lab/scripts/enviar_raw.sh aws-lab/data/escala   # evidência 3 (--summarize)
aws-lab/scripts/executar_glue.sh             # evidência 4; DPU-horas do custo (sem a cópia)
aws-lab/scripts/executar_glue.sh --comparacao   # mesma execução + silver sem partição em analise/
aws-lab/scripts/executar_crawlers.sh
python3 aws-lab/scripts/athena.py consulta aws-lab/scripts/athena/gold_receita_por_categoria.sql  # evidência 5
python3 aws-lab/scripts/athena.py consulta aws-lab/scripts/athena/gold_receita_mensal.sql
python3 aws-lab/scripts/athena.py comparar --mes <AAAA-MM> --repeticoes 5   # seção 3

# 10. fim de CADA sessão: destroy (esvazia e remove o bucket), conferência
#     do que sobrou e, com confirmação, os grupos de log do Glue
aws-lab/scripts/encerrar_sessao.sh           # evidência 6
```

**Observações:**

- `enviar_raw.sh` usa `aws s3 sync --delete`: o `raw/` passa a ter
  exatamente os arquivos do diretório enviado (o reduzido e a escala usam o
  mesmo prefixo, um de cada vez).
- O job sobrescreve as camadas (`overwrite`): rodar de novo sobre o mesmo raw
  dá o mesmo resultado.
- Para trocar o nome do bucket, rode o `destroy` antes: o esvaziador é
  substituído e esvazia o bucket antigo, mas é mais seguro não depender disso.
- Se o `destroy` falhar no meio: `terraform -chdir=aws-lab/infra state list`
  mostra o que ficou; `aws s3 ls s3://<bucket>` mostra se o bucket ainda tem
  objetos; `aws cloudformation describe-stack-events --stack-name
  mercadofacil-bucket` mostra por que a stack não saiu. Rode o
  `encerrar_sessao.sh` de novo.

---

## 2. Custo e dimensionamento

### 2.1 Preços unitários (us-east-1)

Consultados em **2026-12-07** na Price List API pública da AWS
(`https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/<serviço>/current/us-east-1/index.json`),
com a data de publicação de cada tabela. Glue e Athena também foram
conferidos nas páginas de preço; as páginas do S3 e do CloudWatch não
carregaram na consulta, e os valores delas vêm só da Price List API.

| Serviço | Item | Preço | Publicação da tabela | Página |
|---|---|---|---|---|
| S3 Standard | armazenamento, primeiros 50 TB/mês | US$ 0,023 por GB-mês | 2026-11-29 | aws.amazon.com/s3/pricing |
| S3 Standard | armazenamento, próximos 450 TB/mês | US$ 0,022 por GB-mês | 2026-11-29 | idem |
| S3 | PUT, COPY, POST, LIST | US$ 0,005 por 1.000 | 2026-11-29 | idem |
| S3 | GET e demais | US$ 0,0004 por 1.000 | 2026-11-29 | idem |
| S3 | entrada de dados da internet | gratuita | 2026-11-29 | idem |
| Glue | job ETL Spark (Glue 4.0) | US$ 0,44 por DPU-hora, por segundo, mínimo 1 min | 2026-12-01 | aws.amazon.com/glue/pricing |
| Glue | crawler | US$ 0,44 por DPU-hora | 2026-12-01 | idem |
| Glue | Data Catalog | 1 M de objetos e 1 M de requisições/mês grátis; depois US$ 1 por 100.000 objetos e US$ 1 por 1 M de requisições | 2026-12-01 | idem |
| Athena | consulta SQL | US$ 5,00 por TB escaneado, mínimo 10 MB por consulta; DDL e consultas com falha não são cobradas | 2026-12-01 | aws.amazon.com/athena/pricing |
| CloudWatch Logs | ingestão (Standard) | US$ 0,50 por GB, 5 GB/mês grátis | 2026-11-25 | aws.amazon.com/cloudwatch/pricing |
| CloudWatch Logs | armazenamento | US$ 0,03 por GB-mês | 2026-11-25 | idem |

Capacidade (ajuda do AWS CLI, `aws glue get-job-run help`): G.1X = 1 DPU
(4 vCPU, 16 GB); G.2X = 2 DPU; mínimo de 2 workers num job Spark.

### 2.2 Tipo e número de workers

- **Escolha para as medições:** `G.1X × 2` (variáveis `glue_worker_type` e
  `glue_workers`), o mínimo de um job Spark. O dataset em escala tem ~1 GB
  (654 MB de `events.jsonl`): cabe com folga em 2 × 16 GB, e um worker a mais
  só troca tempo por paralelismo, não DPU-horas, enquanto o job paralelizar
  bem.
- **Por que não G.2X+:** o job não tem etapa com muita memória por executor
  (o join com produtos é broadcast; a deduplicação agrupa por `event_id`).
  G.2X dobra a DPU por worker e se justifica com spill para disco, que se
  confere nas métricas do job **[B13]**.
- **Trava de custo:** `timeout` de 30 min, `max_retries = 0`,
  `max_concurrent_runs = 1`. A cópia sem partição da seção 3 **não** é
  argumento padrão do job: só a execução da comparação a pede
  (`executar_glue.sh --comparacao`), e as DPU-horas do custo vêm da execução
  sem ela.
- **Para 1 TB:** a escolha muda (seção 2.4): mais workers para caber na janela
  do lote, e G.2X se a deduplicação de produtos com 1 TB passar a fazer spill.

### 2.3 Medições que alimentam a estimativa **[B13]**

| Execução | Volume de `events.jsonl` | Tempo de execução (s) | Workers × DPU | DPU-horas |
|---|---:|---:|---:|---:|
| reduzido sujo (100.000 eventos) | [B13] | [B13] | 2 × 1 | [B13] |
| escala (5.000.000 eventos) | 654 MB | [B13] | 2 × 1 | [B13] |
| escala com `--comparacao` (só para a seção 3; fora do custo) | 654 MB | [B13] | 2 × 1 | [B13] |

DPU-horas = `ExecutionTime` × workers × DPU por worker / 3600 (o
`executar_glue.sh` imprime a conta). Também se anotam: tamanho da silver e da
gold no S3 (`aws s3 ls --summarize`), DPU-horas dos crawlers (console do
Glue) e bytes escaneados por consulta no Athena.

### 2.4 Estimativa para 1 TB por base

**Premissas:**

1. Cada base (eventos, produtos, reviews, features) tem 1 TB no raw: 4 TB.
2. Frequência: **uma execução completa por dia** (lote diário), 30 dias/mês.
3. Retenção: raw, silver e gold guardados o mês todo (S3 Standard).
4. Processamento: só `events` e `products` passam pelo job (como no pipeline
   montado); `reviews` e `features` entram só como armazenamento.
5. **Tempo extrapolado:** DPU-h(GB) = *a* + *b* × GB, com *a* (custo fixo da
   partida) e *b* (DPU-h por GB) ajustados nas duas medições da seção 2.3,
   crescimento linear (o job é uma leitura, um filtro e um `groupBy`; o
   shuffle cresce com o volume).
6. **Produtos com 1 TB:** o join deixa de ser broadcast (sort-merge, com
   shuffle de 1 TB) e a deduplicação por `product_id` também faz shuffle.
   A medição usa um catálogo pequeno e não captura isso: aplico ao TB de
   produtos uma faixa de ×1 a ×2 o custo por GB dos eventos, e o resultado
   sai como **intervalo**.
7. Consultas: 20 consultas/dia na gold (painel), cada uma lendo a tabela
   inteira; o tamanho da gold vem da medição **[B13]**.
8. Logs: ingestão de 1 GB por execução (premissa conservadora a conferir no
   grupo `/aws-glue/jobs` **[B13]**).

**Conta (por mês):**

| Componente | Conta | Valor |
|---|---|---:|
| S3: raw | 4 TB = 4.096 GB × US$ 0,023 | US$ 94,21 |
| S3: silver + quarentena + gold | (tamanho medido / 654 MB) × 1 TB × US$ 0,023 **[B13]** | [B13] |
| S3: upload do raw (1 vez) | 4 TiB em partes de 8 MiB (premissa: tamanho de parte padrão do AWS CLI) = 524.288 PUT × US$ 0,005/1.000 | US$ 2,62 |
| Glue job | 30 × [*a* + *b* × 1.024 × (1 + fator de produtos 1 a 2)] × US$ 0,44 **[B13]** | [B13] (intervalo) |
| Glue crawlers | 30 × DPU-h medido × US$ 0,44 **[B13]** | [B13] |
| Data Catalog | 1 banco, 4 tabelas e ~115 partições de `ano_mes`: muito abaixo de 1 M de objetos | US$ 0,00 (faixa grátis) |
| Athena | 30 × 20 × tamanho da gold (TB) × US$ 5,00 **[B13]** | [B13] |
| CloudWatch Logs | 30 × 1 GB − 5 GB grátis = 25 GB × US$ 0,50 | US$ 12,50 |
| **Total** | | **[B13]** |

**Quem domina e o que eu mudaria** **[B13]**: o texto final sai das
medições. Hipóteses que as medições vão confirmar ou derrubar:

- se o Glue dominar: processar só a partição do dia (carga incremental) em vez
  de reprocessar 1 TB por dia;
- se o S3 dominar: S3 Lifecycle para mover o raw antigo para uma classe mais
  barata e apagar a quarentena depois de auditada;
- se o Athena dominar: consultar a gold particionada e só as colunas usadas.

---

## 3. Organização física dos dados

**Tabela comparada:** a silver de eventos, em duas organizações.

| | `events` | `events_sem_particao` |
|---|---|---|
| Local | `silver/events/` | `analise/events_sem_particao/` |
| Organização | particionada por `ano_mes` (pastas `ano_mes=AAAA-MM/`) | sem partição; `ano_mes` é coluna comum |
| Quem grava | o job, `partitionBy("ano_mes")` | o job, só na execução com `--comparacao` (`--copia-sem-particao`), relendo a silver gravada |
| Formato e compressão | Parquet, snappy (padrão do Spark) | igual |
| Nº de arquivos | k (um por partição) | k, com `repartition(k)`: as linhas de cada mês ficam espalhadas nos k arquivos |

**Por que o Spark grava as duas, e não um CTAS do Athena:** a única diferença
entre as tabelas tem de ser a partição. Um CTAS do Athena mudaria também a
compressão (o padrão do CTAS em Parquet é GZIP, e o do Spark é snappy), o
número e o tamanho dos arquivos e os row groups. Além disso, um CTAS cria no
máximo 100 partições, e a escala tem ~115 meses. Os testes provam que a cópia
tem o mesmo número de arquivos, a mesma compressão (SNAPPY), os mesmos
registros e nenhuma pasta de partição (`tests/test_etl.py`).

**Consultas** (`aws-lab/scripts/athena/`):

1. `comparacao_um_mes.sql`: eventos e receita por `event_type` **em um mês**
   (`WHERE ano_mes = '<mês>'`);
2. `comparacao_todo_periodo.sql`: contagem por `event_type` **em todo o
   período**, sem filtro.

**Método:** `athena.py comparar` roda cada consulta 5 vezes em cada tabela,
com o reaproveitamento de resultados desligado, e informa os bytes
escaneados (determinísticos: devem ser iguais nas 5) e a **mediana** do tempo
do motor (`EngineExecutionTimeInMillis`), com mínimo e máximo, porque o tempo
de uma tabela de ~100 MB é dominado pela partida da consulta e varia entre
execuções. Também informa o número de arquivos e o volume no S3.

**Resultado [B13]:** tabela gerada pelo `athena.py comparar`, colada aqui.

**Por que a diferença ocorre** (o que se espera; o texto final segue o
medido):

- consulta 1: na tabela particionada, o Athena lê só a pasta do mês
  (**poda de partição**, feita pelo catálogo antes de abrir qualquer arquivo);
  na outra, todos os arquivos têm linhas de todos os meses, e as estatísticas
  min/max de cada row group cobrem o período inteiro, então ele lê a coluna
  `ano_mes` de todos os arquivos para filtrar;
- consulta 2: as duas leem a coluna `event_type` inteira; a diferença deve
  ser pequena. O custo da partição aparece aqui: k arquivos pequenos e a
  listagem de ~115 partições.

---

## 4. IAM de menor privilégio (descrição, nada criado no Lab)

No Lab, a `LabRole` faz tudo (job, crawlers e Athena), porque não se pode
criar roles. Em produção, cada ator teria a sua role. `<bucket>` e `<conta>`
são marcadores.

**4.1 Role do Glue Job** (confiança: `glue.amazonaws.com`)

| Permissão | Recurso | Por quê |
|---|---|---|
| `s3:ListBucket` | `arn:aws:s3:::<bucket>`, com condição `s3:prefix` em `raw/*`, `silver/*`, `quarentena/*`, `gold/*`, `analise/*`, `_metricas/*`, `glue-temp/*` | o Spark lista o prefixo antes de ler e de sobrescrever; `ListBucket` atua no **bucket**, não no objeto |
| `s3:GetObject` | `<bucket>/raw/*`, `<bucket>/scripts/*` | leitura do dataset e do script |
| `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` | `<bucket>/silver/*`, `<bucket>/quarentena/*`, `<bucket>/gold/*`, `<bucket>/analise/*`, `<bucket>/_metricas/*`, `<bucket>/glue-temp/*` | escrita das camadas; `overwrite` apaga o que havia; a etapa gold relê a silver gravada |
| `logs:CreateLogGroup`, `logs:CreateLogStream`, `logs:PutLogEvents` | `arn:aws:logs:us-east-1:<conta>:log-group:/aws-glue/*` | logs contínuos do job |
| `cloudwatch:PutMetricData` | `*`, com condição `cloudwatch:namespace = Glue` | `--enable-metrics` |

Sem `s3:PutObject` em `raw/` (o job nunca altera o dado de origem) e sem
nenhuma permissão de catálogo (o job não usa o Data Catalog).

**4.2 Role dos crawlers** (confiança: `glue.amazonaws.com`)

| Permissão | Recurso |
|---|---|
| `s3:ListBucket` | `<bucket>`, prefixos `gold/*`, `silver/*`, `analise/*` |
| `s3:GetObject` | `<bucket>/gold/*`, `<bucket>/silver/events/*`, `<bucket>/analise/*` |
| `glue:GetDatabase`, `glue:GetTable(s)`, `glue:CreateTable`, `glue:UpdateTable`, `glue:BatchCreatePartition`, `glue:BatchGetPartition`, `glue:BatchUpdatePartition`, `glue:GetPartitions` | catálogo, banco `mercadofacil` e as tabelas dele |
| `logs:CreateLogGroup`, `logs:CreateLogStream`, `logs:PutLogEvents` | `log-group:/aws-glue/crawlers*` |

Sem acesso a `raw/` nem à `quarentena/`, que guarda o texto original e pode
ter dado pessoal (`user_id`).

**4.3 Analista no Athena**

| Permissão | Recurso |
|---|---|
| `athena:StartQueryExecution`, `GetQueryExecution`, `GetQueryResults`, `StopQueryExecution` | workgroup `mercadofacil` |
| `glue:GetDatabase`, `glue:GetTable(s)`, `glue:GetPartition(s)` | banco `mercadofacil` (somente leitura) |
| `s3:ListBucket`, `s3:GetObject` | prefixos `gold/*` (e `silver/*`, `analise/*` só para a comparação) |
| `s3:GetObject`, `s3:PutObject`, `s3:ListBucket` | `athena-results/*` (resultados das consultas) |

A documentação de permissões S3 do Athena (consultada em 2026-12-07) lista
`s3:ListBucket` e `s3:GetObject`/`PutObject`; ela não menciona
`s3:GetBucketLocation`, que por isso ficou de fora. Como não se criam roles
no Lab, esta política não foi testada.

**4.4 Operador (quem roda o Terraform e os scripts)**

`cloudformation:*Stack*` na stack `mercadofacil-bucket`; as ações de bucket
que a stack executa com as credenciais dele (`s3:CreateBucket`,
`DeleteBucket`, `PutBucketPublicAccessBlock`, `PutEncryptionConfiguration`,
`PutBucketOwnershipControls`); `s3:PutObject`/`DeleteObject`/`ListBucket` no
bucket (upload do raw e esvaziamento); `glue:*Job*`, `*Crawler*`,
`*Database*` nos recursos `mercadofacil*`; `athena:*WorkGroup*`;
`logs:DeleteLogGroup` em `/aws-glue/*`; e **`iam:PassRole` só para as roles
do job e dos crawlers, com a condição `iam:PassedToService =
glue.amazonaws.com`**: quem cria o job ou o crawler é quem entrega a role ao
Glue.

---

## 5. Restrições do Learner Lab e como foram contornadas

| Restrição | Contorno | Onde |
|---|---|---|
| `aws_s3_bucket` bloqueado por SCP | bucket criado por uma **stack do CloudFormation** (`aws_cloudformation_stack` com `AWS::S3::Bucket`): o Terraform guarda a stack no state e o `destroy` apaga a stack e o bucket. Reserva: `bucket_via = "cli"` (`aws s3api` por `local-exec`) | `aws-lab/infra/s3.tf`; justificativa em `docs/DECISOES.md` |
| Cada propriedade do bucket é uma chamada de API que a SCP pode negar | BPA, SSE-S3 e Ownership declarados, **cada um desligável** por variável; a sonda testa cada chamada antes do apply. Na reserva por CLI, criar o bucket e aplicar as garantias são recursos separados: desligar uma garantia só reaplica os comandos e não recria (nem apaga) o bucket. Desligados na execução: **[B13]** | `variables.tf`, `s3.tf`, `sonda_lab.sh` |
| O `aws_s3_object` relê o objeto a cada refresh com `HeadObject` e `GetObjectTagging` (provider 5.31.0, `ObjectListTags` em `internal/service/s3/tags.go`), que a SCP pode negar | a sonda testa as duas leituras; reserva `script_via = "cli"` (upload pelo AWS CLI, refeito quando o MD5 do script muda) | `s3.tf`, `sonda_lab.sh` |
| Bucket com objetos não é apagado | `terraform_data` esvaziador (`aws s3 rm --recursive` no destroy), destruído antes do bucket | `s3.tf` |
| Não se criam roles nem policies | job e crawlers usam a `LabRole` por ARN (variável) | `glue.tf` |
| Tags propagadas pela stack seriam mais uma chamada (`PutBucketTagging`) | sem `default_tags` | `versions.tf` |
| Workgroup do Athena pode ser negado | `criar_workgroup = false` usa o `primary` | `athena.tf` |
| Grupos de log do Glue ficam fora do state, com retenção infinita | `encerrar_sessao.sh` lista e apaga, com confirmação | `aws-lab/scripts/` |
| Sessão de ~4 h, credenciais temporárias | roteiro fechado (seção 1), reduzido antes da escala, `destroy` ao fim de cada sessão | seção 1 |
