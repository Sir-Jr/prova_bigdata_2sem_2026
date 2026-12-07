# Regras da camada silver e da quarentena

Regras aplicadas pelo job `aws-lab/job/etl_mercadofacil.py`, o mesmo script na
execução local (Spark 3.5.1, imagem da prova) e no AWS Glue 4.0 (Spark 3.3).
Decisões e alternativas em `docs/DECISOES.md`, seção "Nuvem (AWS)". Os testes
citados estão em `tests/test_etl.py`.

## Camadas

| Camada | Conteúdo | Formato | Organização |
|---|---|---|---|
| raw | tudo o que o gerador produziu, **sem alteração** (inclusive `reviews`, `features`, `titles.txt` e `products.json`) | como chegou | um prefixo |
| silver | `events` e `products` validados, tipados e deduplicados | Parquet (snappy) | `events` particionada por `ano_mes` (de `ts`, em UTC); `products` sem partição |
| quarentena | toda linha recusada, com o texto original e o motivo | Parquet | particionada por `base` (`events`, `products`) |
| gold | `receita_por_categoria` e `receita_mensal_por_categoria` | Parquet, um arquivo por tabela | sem partição |
| `_metricas` | contagens por camada e por motivo, em JSON | texto | — |
| `analise/events_sem_particao` (opcional) | a silver de `events` **gravada**, relida e regravada sem partição, só na execução da comparação no Athena (`aws-lab/nuvem.md` §3) | Parquet (snappy) | sem partição, mesmo nº de arquivos da particionada; `ano_mes` como coluna comum |

Duas etapas: a etapa 1 lê o raw e grava silver e quarentena; a etapa 2 lê a
**silver gravada** e grava a gold. A gold nunca lê o raw.

Parâmetros: `--raw` (prefixo com `events.jsonl` e `products.parquet`),
`--saida` (prefixo das camadas) e, opcional, `--copia-sem-particao` (destino
da cópia acima; não é uma camada e não entra no invariante). No Glue, `--raw`
e `--saida` são argumentos padrão do job (`aws-lab/infra/glue.tf`); a cópia só
é pedida na execução da comparação (`aws-lab/scripts/executar_glue.sh
--comparacao`).

**Escopo da silver.** Só `events` e `products` passam pela silver, porque são
as bases que a gold usa. `reviews` e `features` ficam no raw (sem consumidor na
nuvem; tratar sem uso seria custo sem decisão). Formatos lidos:

- `events.jsonl` (texto): é onde um preço `"abc"` ou um `12.345` pode existir;
- `products.parquet` (tipado): o `products.json` é um array JSON indentado, que
  o Spark só lê inteiro (`multiLine`), como uma unidade só. Um erro perde todos
  os produtos, e em escala (250.000 produtos) a leitura não paraleliza.

## Como os eventos são lidos

Cada linha é lida como texto (`spark.read.text`) e passada pelo `json.loads` do
Python, com os números guardados **como texto exato**. O `from_json` do Spark
não serve: ele passa os números pelo Jackson, que normaliza `12.50` para `12.5`,
`1e2` para `100.0` e `1704067200.0` para `1.7040672E9` (medido no Spark 3.3 e no
3.5, com o mesmo resultado). Assim, a regra de "no máximo 2 casas" e a de
"inteiro" olham o que está no arquivo.

- Linha vazia ou só de espaços: não é registro (regra dos estágios); é contada
  à parte, em `linhas_vazias`.
- BOM (`﻿`) no início da linha é ignorado (regra dos estágios: `utf-8-sig`).
- `NaN` e `Infinity` sem aspas: não são JSON → `JSON_INVALIDO`.
- Chave repetida no mesmo objeto: vale a última (comportamento do `json.loads`).

## Regras de `events`

Todas as colunas são obrigatórias. Uma linha pode ter vários problemas: todos
vão para `motivos`, e o primeiro na ordem da tabela vira o `motivo`.

| Código | Coluna | Regra (o que é válido) | Ação | Exemplo recusado | Teste |
|---|---|---|---|---|---|
| `JSON_INVALIDO` | linha | um objeto JSON | quarentena | `isto não é json`, `[1, 2]`, `{"price": NaN}` | `TestLeituraExata`, `TestBaseSuja` |
| `EVENT_ID_AUSENTE` | `event_id` | presente, não nulo, não vazio nem só espaços; **sem padronizar** (`" evt-1"` é guardado como está e é outro id que `"evt-1"`, como no `event_type` e no `review_id` do `nlp`) | quarentena | sem a chave; `""` | `TestValidarEvento::test_event_id`, `test_event_id_com_espacos_nao_e_padronizado` |
| `EVENT_ID_INVALIDO` | `event_id` | texto (número não vira texto: `5` colidiria com `"5"`) | quarentena | `5`, `true` | `TestValidarEvento::test_event_id` |
| `USER_ID_AUSENTE` | `user_id` | presente e não nulo | quarentena | sem a chave | `TestBaseSuja` |
| `USER_ID_INVALIDO` | `user_id` | inteiro: número inteiro, número com fração zero (`7.0`) ou texto de dígitos (`"7"`), dentro de um long | quarentena | `"abc"`, `2000.5`, `"2000.0"`, `true` | `TestParidadeComNormalizacao::test_inteiro` |
| `PRODUCT_ID_AUSENTE` | `product_id` | presente e não nulo | quarentena | `null` | `TestBaseSuja` |
| `PRODUCT_ID_INVALIDO` | `product_id` | a mesma regra do `user_id` | quarentena | `2000.5` | `TestParidadeComNormalizacao::test_inteiro` |
| `EVENT_TYPE_AUSENTE` | `event_type` | presente, não nulo, não vazio | quarentena | sem a chave; `""` | `TestValidarEvento::test_event_type_sem_padronizar` |
| `EVENT_TYPE_FORA_DO_DOMINIO` | `event_type` | exatamente `view`, `add_to_cart` ou `purchase` (dicionário de dados do README); **sem** padronizar caixa nem espaços | quarentena | `PURCHASE`, `" view"`, `1` | `TestValidarEvento::test_event_type_sem_padronizar` |
| `PRECO_AUSENTE` | `price` | presente e não nulo | quarentena | sem a chave; `null` | `TestValidarPreco` |
| `PRECO_INVALIDO` | `price` | número JSON ou texto com literal decimal (`"20.5"`), finito, com valor absoluto menor que 10¹⁰ (cabe em `decimal(12, 2)`) | quarentena | `"abc"`, `"1_000"`, `"nan"`, `true`, `1e400` | `TestValidarPreco`, `TestParidadeComNormalizacao::test_preco` |
| `PRECO_NEGATIVO` | `price` | ≥ 0 (o **0 é válido**: brinde ou promoção) | quarentena | `-5.00` | `TestValidarPreco` |
| `PRECO_MAIS_DE_2_CASAS` | `price` | o **valor** tem no máximo 2 casas: `12.340` passa (é 12,34), `12.345` não | quarentena | `12.345` | `TestValidarPreco` |
| `TS_AUSENTE` | `ts` | presente e não nulo | quarentena | sem a chave | `TestValidarEvento::test_ts_fora_do_dominio_nao_derruba_o_job` |
| `TS_INVALIDO` | `ts` | inteiro (mesma regra do `user_id`) entre 0 e 253402300799 (9999-12-31T23:59:59Z) | quarentena | `"ontem"`, `1.5`, `-1`, `10**15` | `TestValidarEvento::test_ts_fora_do_dominio_nao_derruba_o_job` |
| `EVENT_ID_DUPLICADO` | `event_id` | entre linhas **válidas** com o mesmo `event_id` e o **mesmo conteúdo normalizado** (retransmissão: `30` e `30.00`, `"2000"` e `2000`, outra ordem de chaves), fica uma | as outras → quarentena | 2ª e 3ª cópia de `evt-dup` | `TestBaseSuja`, `TestValidarEvento::test_conteudo_igual_para_textos_equivalentes` |
| `EVENT_ID_CONFLITANTE` | `event_id` | linhas válidas com o mesmo `event_id` e conteúdo **diferente** (ex.: outro preço) | **todas** → quarentena | as duas cópias de `evt-conf` | `TestBaseSuja::test_quarentena_guarda_linha_original_e_motivos` |

Notas:

- A deduplicação acontece **depois** da validação: uma cópia inválida vai para
  a quarentena pelo próprio motivo e não conta como duplicata (`evt-ok-01` na
  base suja). Na retransmissão, a cópia que fica é escolhida por uma ordem total
  sobre o texto original, independente de partição; como as cópias têm o mesmo
  conteúdo, a silver é a mesma qualquer que seja a escolhida.
- No conflito, escolher uma das versões seria uma decisão de negócio sem base
  nos dados (qual preço vale?): as duas ficam fora, com o motivo, para análise.
- Compra de produto que não está na silver de produtos fica na silver de
  eventos (a linha é válida). O join da gold a exclui, como faz o `sql`, e a
  contagem vai para `_metricas` (`compras_sem_produto`) e para o log.

## Regras de `products`

O Parquet já é tipado. Se o **esquema** não for o esperado (`product_id`
inteiro, `category` texto, `price` numérico), o job **falha** antes de gravar,
com a mensagem do esquema: é mudança de esquema, não uma linha suja
(`test_esquema_de_produtos_errado_para_o_job`).

| Código | Coluna | Regra | Ação | Exemplo recusado | Teste |
|---|---|---|---|---|---|
| `PRODUCT_ID_AUSENTE` | `product_id` | não nulo | quarentena | `null` | `TestBaseSuja` |
| `PRODUCT_ID_DUPLICADO` | `product_id` | fica a **primeira linha do arquivo**, a mesma regra e o mesmo mecanismo do `sql` (`ROW_NUMBER` sobre a posição); a deduplicação vem **antes** da validação, também como no `sql` | as outras → quarentena | 2ª ocorrência do `2000` | `TestMesmaRegraDoSql::test_produto_repetido_com_outra_categoria` |
| `CATEGORIA_AUSENTE` | `category` | não nula e diferente de `""` (mesma regra do `sql`: `" "` passa) | quarentena | `""`, `null` | `TestValidarProduto` |
| `PRECO_AUSENTE` | `price` | não nulo | quarentena | `null` | `TestValidarProduto` |
| `PRECO_INVALIDO` | `price` | finito e com valor absoluto menor que 10¹⁰ | quarentena | `NaN`, `inf` | `TestValidarProduto` |
| `PRECO_NEGATIVO` | `price` | ≥ 0 | quarentena | `-1.0` | `TestBaseSuja` |
| `PRECO_MAIS_DE_2_CASAS` | `price` | no máximo 2 casas (o double é lido pelo menor texto que o representa: `1.234`) | quarentena | `1.234` | `TestBaseSuja` |

Limitação: "primeira linha do arquivo" só tem significado garantido com **um**
arquivo de produtos. Com vários arquivos no prefixo, a ordem entre eles não é
definida, no `sql` e no job.

## Tipos na silver

| Tabela | Coluna | Tipo |
|---|---|---|
| `events` | `event_id`, `event_type` | string |
| `events` | `user_id`, `product_id`, `ts` | bigint |
| `events` | `price` | decimal(12, 2) |
| `events` | `ano_mes` (partição) | string `AAAA-MM`, de `ts` em UTC |
| `products` | `product_id` | bigint |
| `products` | `category`, `brand`, `title` | string |
| `products` | `price` | decimal(12, 2) |

O preço sai do texto validado direto para `decimal`, sem passar por float.

## Formato da quarentena

Uma linha por registro recusado. Por isso, uma linha com dois problemas conta
**uma vez** no invariante.

| Coluna | Conteúdo |
|---|---|
| `base` (partição) | `events` ou `products` |
| `linha_original` | eventos: o texto exato da linha; produtos: a linha do Parquet em JSON, **com os campos nulos** (`"category":null`; por padrão o `to_json` os omitiria) |
| `motivo` | o primeiro motivo, pela ordem das tabelas acima |
| `motivos` | todos os motivos da linha (array) |

Sem data de processamento: rodar de novo sobre o mesmo raw produz a mesma
quarentena.

## Invariante e métricas

`registros no raw = silver + quarentena`, por base, conferido **duas vezes** no
job, que falha se a conta não fechar:

1. antes de gravar: os registros do raw contados direto da fonte (linhas não
   vazias do texto; linhas do Parquet), contra a classificação;
2. depois de gravar: silver e quarentena relidas do disco (ou do S3).

As contagens vão para `_metricas` (JSON) e para o log (CloudWatch no Glue).

## Gold

| Tabela | Colunas | Regra |
|---|---|---|
| `receita_por_categoria` | `category`, `revenue` decimal(22, 2), `compras` | a regra de cálculo do estágio `sql`: compras (`event_type = 'purchase'`) no join com o catálogo deduplicado, categoria não vazia, soma do preço por categoria |
| `receita_mensal_por_categoria` | `ano_mes`, `category`, `revenue`, `compras`, `ticket_medio` | a mesma regra, por mês; `ticket_medio = revenue / compras`, arredondado a 2 casas |

- **Entrada limpa:** a `receita_por_categoria` é igual à saída do estágio `sql`
  (`TestMesmaRegraDoSql`, inclusive com produto repetido de outra categoria).
- **Entrada suja:** a gold difere do `sql` exatamente nas compras que foram para
  a quarentena. O `sql` transforma preço inválido em nulo e mantém a compra; a
  silver a recusa, com motivo. Nada some em silêncio: a diferença está na
  quarentena.
- A receita fica em `decimal(22, 2)`, o tipo que o `SUM` dá a um
  `decimal(12, 2)`, sem estreitar: com o ANSI desligado (padrão no Spark 3.3
  e no 3.5), um cast que estoura vira `null` em silêncio (medido: 1.000.001
  compras de 9.999.999.999,99 num `decimal(18, 2)` dão `null`).
- A soma é em `decimal`, exata. O `sql` soma em double e arredonda na saída;
  com preços de 2 casas, os dois dão o mesmo valor.
- Leitura da tabela mensal: o gerador cria 1 evento por minuto e sorteia a
  categoria de modo uniforme, então a série sai praticamente plana por
  construção (`docs/analise.md` §2.4). A tabela existe pela estrutura (painel,
  consultas por mês no Athena), não por um padrão nos dados.

## Execução local

Como reproduzir, da raiz do projeto (sem rede e sem AWS, cerca de 1 minuto):

```bash
docker build -t mercadofacil .
aws-lab/scripts/executar_job_local.sh        # VOLUME, SEED e TAXA são opcionais
```

O script gera um volume reduzido com o `gerar_dados.py` (a sujeira do gerador
é zero por construção), injeta sujeira conhecida com o `sujar_dados.py` (seed
fixa, cerca de 1% das linhas, com um manifesto do que foi injetado), roda o job
sobre o volume limpo e sobre o sujo, roda o estágio `sql` sobre o volume limpo e
confere tudo com o `conferir_execucao_local.py`, que não reaproveita a lógica do
job. Os dados ficam em `aws-lab/data/reduzido/` (fora do git e da imagem).

Resultado da execução de 2026-12-07 (copiado de
`aws-lab/data/reduzido/relatorio_local.md`):

Volume: 100000 eventos (gerar_dados.py --modo escala --seed 42), sujeira com taxa 0.01.
Spark 3.5.1; job sobre o raw sujo em 26 s; total 63 s.

### Contagens por camada (entrada suja)

| Base | Registros no raw | Silver | Quarentena | Linhas vazias |
|---|---:|---:|---:|---:|
| events | 100176 | 99150 | 1026 | 72 |
| products | 5005 | 4990 | 15 | — |

### Quarentena por motivo (job × sujeira injetada)

| Base | Motivo | Job | Injetado |
|---|---|---:|---:|
| events | `EVENT_ID_AUSENTE` | 89 | 89 |
| events | `EVENT_ID_CONFLITANTE` | 180 | 180 |
| events | `EVENT_ID_DUPLICADO` | 86 | 86 |
| events | `EVENT_TYPE_FORA_DO_DOMINIO` | 76 | 76 |
| events | `JSON_INVALIDO` | 85 | 85 |
| events | `PRECO_INVALIDO` | 89 | 89 |
| events | `PRECO_MAIS_DE_2_CASAS` | 98 | 98 |
| events | `PRECO_NEGATIVO` | 78 | 78 |
| events | `PRODUCT_ID_AUSENTE` | 83 | 83 |
| events | `TS_AUSENTE` | 86 | 86 |
| events | `USER_ID_INVALIDO` | 76 | 76 |
| products | `CATEGORIA_AUSENTE` | 5 | 5 |
| products | `PRECO_NEGATIVO` | 5 | 5 |
| products | `PRODUCT_ID_DUPLICADO` | 5 | 5 |

### Conferências

- [OK] events: 100176 no raw = 99150 silver + 1026 quarentena (arquivos gravados)
- [OK] events: `registros_raw` do job igual ao da sujeira injetada
- [OK] events: `silver` do job igual ao da sujeira injetada
- [OK] events: `quarentena` do job igual ao da sujeira injetada
- [OK] events: `por_motivo` do job igual ao da sujeira injetada
- [OK] products: 5005 no raw = 4990 silver + 15 quarentena (arquivos gravados)
- [OK] products: `registros_raw` do job igual ao da sujeira injetada
- [OK] products: `silver` do job igual ao da sujeira injetada
- [OK] products: `quarentena` do job igual ao da sujeira injetada
- [OK] products: `por_motivo` do job igual ao da sujeira injetada
- [OK] entrada limpa: gold `receita_por_categoria` igual ao estágio sql (5 categorias)
- [OK] entrada suja: gold `receita_por_categoria` igual à recomputação em pandas a partir da silver

Silver de eventos: 3 partições `ano_mes`, 3 arquivos Parquet, 598.7 KiB por arquivo em média.

### Gold `receita_por_categoria` (entrada suja)

| category | revenue | compras |
|---|---:|---:|
| casa | 468934.47 | 1858 |
| eletronicos | 497329.69 | 1985 |
| esporte | 491995.43 | 1945 |
| livros | 500610.89 | 1967 |
| moda | 501501.52 | 1978 |

Compras de produto fora da silver de produtos (fora da gold): 17.

Leitura: os 11 tipos de sujeira de eventos que geram quarentena e os 3 de
produtos aparecem exatamente com a quantidade injetada (a linha vazia injetada
não é registro e aparece só em "linhas vazias"); o conflito conta 2 por injeção
(a original e a cópia saem). As 17 compras fora da gold são todas de produtos
do catálogo que foram para a quarentena: 10 com preço negativo e 7 com
categoria vazia (conferido com pandas sobre a silver e a quarentena).
