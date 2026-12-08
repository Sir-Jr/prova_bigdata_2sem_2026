# Nuvem (AWS Learner Lab): reprodução, custo, organização física e IAM

> Estado: executado no Learner Lab em duas sessões (2026-12-07, 20:30–20:55,
> e 2026-12-08, 00:05–02:20). Todos os números das seções 2 e 3 são medidos
> nessas execuções; as saídas (mascaradas) estão em `aws-lab/evidencias/saidas/`
> e os prints em `aws-lab/evidencias/`. O resumo da execução está na seção 6.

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
# 4. credenciais: AWS Details → AWS CLI: Show → cole as três linhas
#    (aws_access_key_id, aws_secret_access_key, aws_session_token) no perfil
#    [default] de ~/.aws/credentials, fora do repositório. A AWS CLI e o
#    Terraform leem o perfil sozinhos. Não defina AWS_PROFILE nem exporte
#    AWS_ACCESS_KEY_ID no shell: teriam prioridade sobre o arquivo.
#    (Alternativa: aws-lab/.env com as variáveis AWS_*, ignorado pelo git; os
#    scripts o carregam se existir.)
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
S3_PARALELO=2 aws-lab/scripts/enviar_raw.sh aws-lab/data/escala   # evidência 3 (--summarize)
#    S3_PARALELO=2: com upload lento (~0,4 MiB/s) o paralelismo padrão da CLI
#    deu RequestTimeout; com 2 partes de 16 MiB por vez o envio levou ~37 min.
aws-lab/scripts/executar_glue.sh             # evidência 4; DPU-horas do custo (sem a cópia)
GLUE_WORKERS=6 aws-lab/scripts/executar_glue.sh --comparacao   # + silver sem partição em analise/ (6 workers: ~5 min)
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
  (654 MB de `events.jsonl`) e coube com folga.
- **O que a medição corrigiu:** no B12 escrevi que um worker a mais "só troca
  tempo por paralelismo, não DPU-horas". Não é bem assim: com 2 workers, um é
  o **driver** e só um é executor (o log contínuo da execução de 2 workers tem
  apenas os streams `driver` e `-1`). Metade das DPUs paga o driver. Com 6
  workers (1 driver e 5 executores), a escala levou 300 s e **0,50 DPU-h,
  mesmo gravando a cópia extra da seção 3**, contra 1.016 s e 0,56 DPU-h com
  2 workers sem a cópia. Para volume grande, mais workers diluem o driver e
  **reduzem** as DPU-horas; o padrão de 2 fica para o volume do Lab.
- **Por que não G.2X+:** o job não tem etapa com muita memória por executor
  (o join com produtos é broadcast; a deduplicação agrupa por `event_id`).
  G.2X dobra a DPU por worker e só se justificaria com spill para disco. As
  duas execuções da escala terminaram sem erro de memória com G.1X; o
  detalhe de spill por estágio não foi conferido (os grupos de log foram
  apagados no encerramento).
- **Trava de custo:** `timeout` de 30 min, `max_retries = 0`,
  `max_concurrent_runs = 1`. A cópia sem partição da seção 3 **não** é
  argumento padrão do job: só a execução da comparação a pede
  (`executar_glue.sh --comparacao`), e as DPU-horas do custo vêm da execução
  sem ela.
- **Para 1 TB:** a escolha muda (seção 2.4, "Janela do lote"): o
  reprocessamento diário completo não cabe nem no timeout de 30 min nem num
  dia com poucos workers; com carga incremental, ~60 a 90 workers G.1X por
  ~40 min a ~1,5 h, com o timeout ajustado para ~2 h (`glue_timeout_minutos`). G.2X só se a
  deduplicação de produtos com 1 TB passar a fazer spill.

### 2.3 Medições que alimentam a estimativa

**Glue Job** (G.1X, Glue 4.0; `executar_glue.sh`, conferido no print 4):

| Execução | `events.jsonl` | Tempo de execução (s) | Workers × DPU | DPU-horas |
|---|---:|---:|---:|---:|
| reduzido sujo (100.000 eventos), sessão 1 | 12.938.027 B (0,0121 GiB) | 117 | 2 × 1 | 0,0650 |
| escala (5.000.000 eventos), sessão 2 | 653.947.457 B (0,609 GiB) | 1.016 | 2 × 1 | 0,5644 |
| escala com `--comparacao` (só para a seção 3; fora do custo) | 653.947.457 B | 300 | 6 × 1 | 0,5000 |

DPU-horas = `ExecutionTime` × workers × DPU por worker / 3600. O job da
escala leu 5.000.000 eventos e 250.000 produtos, sem nenhum registro em
quarentena (o gerador produz dados limpos), e gravou 5 linhas na gold de
receita e 575 na receita mensal. O reduzido sujo deu, na nuvem, o mesmo
resultado da execução local: 7 de 7 conferências iguais
(`comparar_nuvem_local.py`; métricas, gold linha a linha, silver e
quarentena).

**Crawlers** (campo `DPUHour` de `aws glue list-crawls`):

| Execução | gold | silver | Total |
|---|---:|---:|---:|
| reduzido | 0,0375 | 0,0438 | 0,0813 DPU-h |
| escala | 0,1109 | 0,1121 | 0,2230 DPU-h |

**Tamanhos no S3 depois do job da escala** (`aws s3 ls --summarize`):

| Prefixo | Objetos | Bytes |
|---|---:|---:|
| `raw/` (os 7 arquivos) | 7 | 984.256.527 |
| `silver/events/` (115 partições de `ano_mes`) | 115 | 99.025.484 |
| `silver/products/` | 1 | 2.506.307 |
| `quarentena/` | 0 | 0 |
| `gold/` (2 tabelas) | 2 | 10.628 |
| `analise/events_sem_particao/` (só com `--comparacao`) | 115 | 115.940.304 |

Esses tamanhos são da execução de 2 workers. A execução de 6 workers regravou
a silver de eventos com 102.630.144 bytes (tabela da seção 3): o mesmo
conteúdo (os mesmos 5.000.000 registros). A causa provável é a divisão em
mais tarefas, que muda os row groups e a compressão; não investiguei. A silver de eventos tem 15,1% do tamanho do `events.jsonl` (Parquet snappy
contra JSON em texto), e a de produtos 7,1% do `products.json`. Os 115
arquivos de eventos têm ~0,86 MB em média: arquivos pequenos, como previsto
no B11.

**Athena:** a consulta da gold escaneou 211 bytes (cobrada pelo mínimo de
10 MB por consulta); a da receita mensal, 8.181 bytes.

**Crédito do Lab:** o painel ainda mostrava "Used $0 of $50" às ~02:20 de
2026-12-08, logo depois do destroy. O painel do Learner Lab atualiza com
atraso. Pelo medido: 1,4337 DPU-h × US$ 0,44 ≈ **US$ 0,63** de Glue (jobs e
crawlers das duas sessões), mais menos de US$ 0,01 de S3 e Athena.

### 2.4 Estimativa para 1 TB por base

**Premissas:**

1. Cada base (eventos, produtos, reviews, features) tem 1 TB no raw: 4 TB.
   **Dado real com período fixo, não o gerador:** o gerador cria um evento
   por minuto a partir de uma data fixa (`TS_BASE + i × 60`), então mais
   eventos significam um período mais longo, não meses mais cheios. Com
   1 TiB de `events.jsonl` (~130,8 bytes por evento) ele geraria ~8,4 bilhões
   de eventos, ~16 mil anos e ~191.800 partições de `ano_mes`, cada uma com
   os mesmos ~0,86 MB de hoje, e o `ts` passaria do ano 9999 (comportamento
   do Spark com essas datas não conferido). Isso não representa um negócio
   real. A estimativa supõe **1 TB de dados reais cobrindo o mesmo período
   da escala (~9,5 anos, ~115 meses), com meses mais densos**: cada partição
   teria ~1,35 GB na silver (155 GB / 115).
2. Frequência: **uma execução completa por dia** (lote diário), 30 dias/mês.
3. Retenção: raw, silver e gold guardados o mês todo (S3 Standard).
4. Processamento: só `events` e `products` passam pelo job (como no pipeline
   montado); `reviews` e `features` entram só como armazenamento.
5. **Tempo extrapolado:** DPU-h(GB) = *a* + *b* × GB, com *a* (custo fixo da
   partida) e *b* (DPU-h por GB) ajustados nas duas medições de 2 workers da
   seção 2.3, crescimento linear (o job é uma leitura, um filtro e um
   `groupBy`; o shuffle cresce com o volume). Resultado:
   **a = 0,0549 DPU-h e b = 0,8366 DPU-h/GiB** (GB = 2³⁰ bytes, como no
   resto da conta). É uma extrapolação de 0,6 GiB para 1.024 GiB, mais de
   1.000 vezes o volume medido: o número dá a ordem de grandeza, não um
   orçamento. A reta passa exatamente pelos dois pontos, então não há teste
   de linearidade; e os dois medem cargas um pouco diferentes (o reduzido é
   sujo, com quarentena e duplicatas; a escala é limpa). Com 2 workers,
   metade das DPUs é do driver (seção 2.2): com mais workers o *b* real tende
   a ser menor, então a conta é conservadora.
6. **Produtos com 1 TB:** o join deixa de ser broadcast (sort-merge, com
   shuffle de 1 TB) e a deduplicação por `product_id` também faz shuffle.
   A medição usa um catálogo pequeno e não captura isso: aplico ao TB de
   produtos uma faixa de ×1 a ×2 o custo por GB dos eventos, e o resultado
   sai como **intervalo**.
7. Consultas: 20 consultas/dia na gold (painel), cada uma lendo a tabela
   inteira. A gold é agregada (categoria e mês) e não cresce com o volume:
   10,6 KB medidos, então cada consulta paga o mínimo de 10 MB.
8. Silver: mesma proporção medida (15,1% do JSON de eventos e 7,1% do JSON
   de produtos); premissa: o 1 TB de cada base é medido em JSON.
9. Crawlers: o tempo depende do número de arquivos e partições, não do
   volume. Com a premissa 1 (as mesmas ~115 partições, com arquivos maiores),
   o DPU-h medido na escala (0,2230) se mantém. Com o período do gerador
   (~191.800 partições), não se manteria.
10. Logs: ingestão de 1 GB por execução. **Não medido:** os grupos de log
    foram apagados no encerramento sem anotar o `storedBytes` (falha minha
    no roteiro); fica como premissa conservadora.

**Conta (por mês):**

| Componente | Conta | Valor |
|---|---|---:|
| S3: raw | 4 TB = 4.096 GB × US$ 0,023 | US$ 94,21 |
| S3: silver + quarentena + gold | (0,1514 + 0,0711) × 1.024 GB = 227,9 GB × US$ 0,023 (a gold, ~10 KB, é desprezível) | US$ 5,24 |
| S3: upload do raw (1 vez) | 4 TiB em partes de 8 MiB (premissa: tamanho de parte padrão do AWS CLI) = 524.288 PUT × US$ 0,005/1.000 | US$ 2,62 |
| Glue job | 30 × [0,0549 + 0,8366 × 1.024 × (1 + fator de produtos 1 a 2)] × US$ 0,44 = 30 × (1.713,4 a 2.570,1 DPU-h) × US$ 0,44 | US$ 22.617,28 a US$ 33.925,56 |
| Glue crawlers | 30 × 0,2230 DPU-h × US$ 0,44 | US$ 2,94 |
| Data Catalog | 1 banco, 4 tabelas e ~115 partições de `ano_mes` (premissa 1): muito abaixo de 1 M de objetos | US$ 0,00 (faixa grátis) |
| Athena | 30 × 20 consultas × 10 MB (mínimo cobrado) = 0,0057 TB × US$ 5,00 | US$ 0,03 |
| CloudWatch Logs | 30 × 1 GB − 5 GB grátis = 25 GB × US$ 0,50 | US$ 12,50 |
| **Total** | | **US$ 22.734,82 a US$ 34.043,10 por mês** |

**Janela do lote:** as contas acima usam DPU-horas. Em tempo de relógio, com
o reprocessamento diário completo (1.713 a 2.570 DPU-h por execução):

| Workers G.1X | Duração de uma execução | Cabe no timeout de 30 min? | Cabe num dia? |
|---:|---:|---|---|
| 10 | 171 a 257 h | não | não |
| 108 | 15,9 a 23,8 h | não | sim, no limite |
| ~3.400 a 5.100 | 30 min | só assim | sim |

O reprocessamento completo não cabe no timeout de 30 min com nenhum número
razoável de workers, e com 10 workers não cabe nem num dia. Isso reforça a
carga incremental: com 1/30 do volume por dia (57 a 86 DPU-h), 60 a 90
workers levam de ~40 min a ~1,5 h, e o `glue_timeout_minutos` teria de subir
para ~2 h.
O timeout de 30 min é uma trava de custo para o volume do Lab, não para 1 TB.
O número de workers também esbarra nas cotas do Glue da conta, que não
conferi.

**Quem domina:** o **Glue Job**, com mais de 99% do total. Todo o resto
(S3, crawlers, catálogo, Athena e logs) soma US$ 117,54 por mês. Duas causas,
ambas medidas:

1. **A premissa de reprocessar 1 TB por dia.** O lote diário relê o raw
   inteiro, mesmo que só o último dia tenha mudado.
2. **A leitura dos eventos por UDF Python** (`json.loads` linha a linha,
   escolhida no B11 para preservar o texto exato dos números). Com 2 workers,
   o job inteiro processou ~4.900 eventos por segundo (5.000.000 em 1.016 s, com um único executor); cada linha atravessa a
   fronteira JVM ↔ Python.

**O que eu mudaria, nesta ordem:**

- **Carga incremental:** processar só a partição do dia (`ano_mes` ou uma
  data de ingestão) e acrescentar à silver, em vez de reprocessar o
  histórico. Se o volume novo por dia for 1/30 do total, o custo do job cai
  na mesma proporção. É a mudança de maior efeito.
- **Mais workers por execução:** com 6 workers a escala gastou 0,50 DPU-h
  contra 0,56 com 2, mesmo gravando uma cópia extra (seção 2.2).
- **Tirar a UDF do caminho comum:** ler com o leitor JSON nativo do Spark
  (JVM) e usar o `json.loads` só nas linhas em que o número precisa do texto
  exato, ou usar uma UDF vetorizada (pandas/Arrow) *(complemento)*. Isso
  troca parte da exatidão garantida no B11 por velocidade e exige refazer os
  testes de paridade.
- **S3** (US$ 99 por mês, quase tudo raw): S3 Lifecycle para mover o raw
  antigo para uma classe mais barata, já que o reprocessamento passa a ser
  incremental.
- **Athena:** já custa centavos, porque a gold é pequena e agregada.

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

**Resultado** (2026-12-08 01:30, mês `2028-06`, 5 execuções por consulta,
reaproveitamento de resultados desligado; execuções no print
`extra_e_athena_consultas_recentes.png`):

| Consulta | Tabela | Bytes escaneados | Motor, mediana (ms) | mín. | máx. |
|---|---|---:|---:|---:|---:|
| um mês | `events` (particionada) | 194.422 | 622 | 574 | 777 |
| um mês | `events_sem_particao` | 26.730.487 | 814 | 568 | 1.143 |
| todo o período | `events` (particionada) | 1.282.755 | 1.150 | 932 | 1.813 |
| todo o período | `events_sem_particao` | 1.282.714 | 730 | 693 | 1.241 |

| Tabela | Arquivos Parquet | Bytes no S3 |
|---|---:|---:|
| `events` | 115 | 102.630.144 |
| `events_sem_particao` | 115 | 115.940.304 |

Os bytes escaneados foram iguais nas 5 execuções de cada consulta. Os tempos
variaram até ~2× entre execuções.

**Por que a diferença ocorre:**

- **Consulta de um mês:** a tabela particionada escaneou **137 vezes menos**
  (194 KB contra 26,7 MB). O Athena lê só a pasta `ano_mes=2028-06/`: é a
  **poda de partição**, decidida pelo catálogo antes de abrir qualquer
  arquivo. Na outra tabela, cada um dos 115 arquivos tem linhas de todos os
  meses, e as estatísticas min/max de cada row group cobrem o período
  inteiro. Por isso ele precisa ler as colunas da consulta em todos os
  arquivos para filtrar. Como o Athena cobra por byte escaneado, essa é
  também a diferença de custo, para uma tabela de 1 TB. Aqui as duas pagaram
  o mínimo de 10 MB.
- **Consulta de todo o período:** os bytes são praticamente iguais, porque as
  duas leem a coluna `event_type` inteira e não há partição a podar. A
  mediana da particionada foi maior (1.150 contra 730 ms), mas as faixas se
  sobrepõem: o mínimo da particionada (932 ms) fica abaixo do máximo da outra
  (1.241 ms). Com 5 execuções e variação de até 2×, é uma **tendência, não
  uma conclusão**. A explicação provável é o custo de listar e planejar 115
  partições com arquivos de ~0,9 MB, o preço da partição quando a consulta
  não filtra por ela. A diferença sólida da comparação é a de bytes.
- **Tamanho:** a cópia sem partição ocupa 13% a mais (116 contra 103 MB).
  Misturar todos os meses no mesmo arquivo deixa cada coluna menos
  homogênea, e a compressão rende menos.

**Conclusão:** particionar pela coluna usada nos filtros (`ano_mes`) é a
escolha certa para o painel, que consulta por mês. No volume do Lab, ~115
arquivos de 0,9 MB são pequenos demais. Com 1 TB de dados reais no mesmo
período (premissa 1 da seção 2.4), cada mês teria ~1,35 GB na silver e os
arquivos ficariam grandes o bastante. Com o gerador, não: 1 TB viraria
~191.800 meses com os mesmos 0,9 MB, e a partição por mês passaria a ser um
problema (partições demais para o catálogo e para o planejamento do
Athena); aí a partição teria de ser mais grossa, por ano.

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
| `aws_s3_bucket` bloqueado por SCP. **Causa medida pela sonda:** das 15 leituras que o `aws_s3_bucket` 5.31.0 faz depois de criar o bucket, só `s3:GetObjectLockConfiguration` é negada (AccessDenied); o provider só tolera `MethodNotAllowed`, `NotImplemented` e `ObjectLockConfigurationNotFound` nessa leitura, e o recurso falha | bucket criado por uma **stack do CloudFormation** (`aws_cloudformation_stack` com `AWS::S3::Bucket`): o Terraform guarda a stack no state e o `destroy` apaga a stack e o bucket. Reserva: `bucket_via = "cli"` (`aws s3api` por `local-exec`) | `aws-lab/infra/s3.tf`; justificativa em `docs/DECISOES.md` |
| Cada propriedade do bucket é uma chamada de API que a SCP pode negar | BPA, SSE-S3 e Ownership declarados, **cada um desligável** por variável; a sonda testa cada chamada antes do apply. Na reserva por CLI, criar o bucket e aplicar as garantias são recursos separados: desligar uma garantia só reaplica os comandos e não recria (nem apaga) o bucket. Na execução, a sonda deu as três chamadas como PERMITIDAS e nenhuma foi desligada (prints `extra_b` e `extra_b2`) | `variables.tf`, `s3.tf`, `sonda_lab.sh` |
| O `aws_s3_object` relê o objeto a cada refresh com `HeadObject` e `GetObjectTagging` (provider 5.31.0, `ObjectListTags` em `internal/service/s3/tags.go`), que a SCP pode negar | a sonda testa as duas leituras; reserva `script_via = "cli"` (upload pelo AWS CLI, refeito quando o MD5 do script muda) | `s3.tf`, `sonda_lab.sh` |
| Bucket com objetos não é apagado | `terraform_data` esvaziador (`aws s3 rm --recursive` no destroy), destruído antes do bucket | `s3.tf` |
| Não se criam roles nem policies | job e crawlers usam a `LabRole` por ARN (variável) | `glue.tf` |
| Tags propagadas pela stack seriam mais uma chamada (`PutBucketTagging`) | sem `default_tags` | `versions.tf` |
| Workgroup do Athena pode ser negado | `criar_workgroup = false` usa o `primary` | `athena.tf` |
| Grupos de log do Glue ficam fora do state, com retenção infinita | `encerrar_sessao.sh` lista e apaga, com confirmação | `aws-lab/scripts/` |
| Sessão de ~4 h, credenciais temporárias | roteiro fechado (seção 1), reduzido antes da escala, `destroy` ao fim de cada sessão | seção 1 |
| Credenciais de uma sessão encerrada continuam respondendo ao `sts get-caller-identity`, mas todas as outras chamadas são negadas pela política `voc-cancel-cred` | a validação das credenciais faz também uma chamada que depende de permissão (`s3api list-buckets`) | `comum.sh` |
| Crawler criado em paralelo com o bucket recusava o alvo (404): o caminho vem de uma variável e não cria dependência implícita com a stack | `depends_on = [terraform_data.esvaziador]` nos crawlers (o esvaziador só existe depois do bucket) | `glue.tf`, `tests/test_infra.py` |
| Upload lento (~0,4 MiB/s) e paralelismo padrão da CLI: `RequestTimeout` nas partes do multipart | `S3_PARALELO=2` no `enviar_raw.sh` (config temporária com 2 partes de 16 MiB por vez e 10 tentativas) | `enviar_raw.sh` |
| O console mostra o ID da conta no cabeçalho, e o nome da stack do próprio Lab termina com o número da conta | os prints do console são mascarados com um retângulo sólido gravado nos pixels; as saídas de terminal passam pelo `mascarar`, que cobre também o ARN encurtado pelo Terraform (`us-east-1:033871...`) | `comum.sh`, `registrar.sh` |

**Diferença entre nuvem e local:** no S3, o Glue grava objetos vazios
`silver_$folder$`, `gold_$folder$` e `quarentena_$folder$` (marcadores de pasta
do conector S3 do Hadoop; print `extra_c`). Eles não entram nas tabelas,
porque os crawlers apontam para as subpastas, e o esvaziador os apaga no
destroy.

---

## 6. Execução no Learner Lab (B13)

| Etapa | Resultado | Evidência |
|---|---|---|
| Credenciais e identidade | `assumed-role/voclabs/...`, conta mascarada | `01_sts_get_caller_identity.png` |
| Sonda de permissões | 1 negada (`GetObjectLockConfiguration`), todas as chamadas da infra permitidas | `saidas/sonda.txt` |
| `terraform plan` e `apply` | 8 recursos, sem erros (sessão 2, 00:07) | `02_terraform_apply.png`, `saidas/plan.txt` |
| Reduzido sujo (sessão 1) | job SUCCEEDED em 117 s; nuvem igual ao local (7 de 7) | `saidas/glue_reduzido.txt`, `saidas/comparar_reduzido.txt` |
| Escala no `raw/` | 7 arquivos, 938,7 MiB | `03_s3_dataset_escala.png` |
| Job da escala | SUCCEEDED, 1.016 s, 2 workers; com a cópia, 300 s, 6 workers | `04_glue_job_succeeded.png`, `saidas/glue_escala*.txt` |
| Crawlers e catálogo | 4 tabelas; `events` com partição `ano_mes` | `extra_d_glue_catalogo.png` |
| Athena | gold com 5 categorias; comparação da seção 3 | `05_athena_gold.png` (o editor não mostra data e hora; elas estão no complemento `extra_e_athena_consultas_recentes.png`: a mesma consulta, às 2026-12-08 01:52:38, com os mesmos 451 ms e 0,21 KB) |
| Bucket privado | bloqueio público, ACLs desabilitadas e SSE-S3 | `extra_a_cloudformation_stack.png`, `extra_b*.png`, `extra_c_s3_camadas.png` |
| `terraform destroy` | 8 recursos destruídos; conferência sem sobras; 4 grupos de log apagados | `06_terraform_destroy.png`, `saidas/destroy2.txt`, `saidas/conferencia_destroy2.txt` |

Nas duas sessões, o destroy rodou ao fim; nada ficou criado entre elas.

**Como o print 6 foi obtido:** o estudante rodou o destroy no terminal
(`date; terraform ... destroy ... | sed`) e o pôs em segundo plano enquanto
ele rodava; por isso a saída foi para um arquivo, e não para a tela. O print
mostra esse arquivo exibido logo depois do fim do comando: a data (02:18:07)
é a do `date` que abriu o próprio comando, e as linhas são a saída real do
Terraform, sem edição (a conta encurtada no ARN foi coberta no print). A
saída completa está em `saidas/destroy2.txt`.
