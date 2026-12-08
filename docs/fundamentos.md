# Fundamentos de Big Data — MercadoFacil

> Números medidos nos dados fornecidos (`data/amostra/`) e no dataset em
> escala gerado com `gerar_dados.py --modo escala` (seed 42, em
> `aws-lab/data/escala/`, não versionado), além das execuções do B11 e do
> B13. A conta do HDFS está no fim do documento.

## 1. Características de Big Data na MercadoFacil

**Como escolhi as características:** uma característica só entra se os dados
a sustentarem com números. Por isso volume, variedade, veracidade e valor
entram, e a velocidade fica de fora, com o motivo explicado.

**Os dados medidos:**

| Base | Amostra | Escala | Formatos |
|---|---:|---:|---|
| eventos | 60 (7.730 B) | 5.000.000 (653.947.457 B em JSON Lines; 88.883.519 B em Parquet) | JSON Lines, Parquet |
| produtos | 10 | 250.000 (35.255.819 B em JSON) | JSON (array indentado), Parquet |
| avaliações | 15 | 1.250.000 (150.439.717 B) | JSON Lines |
| features do modelo | 60 × 6 | 5.000.000 × 6 (48.040.028 B) | Parquet |
| títulos | 10 linhas | 250.000 linhas (5.231.908 B) | texto |
| **total no `raw/` do S3** | | **984.256.527 B (938,7 MiB)** | |

### 1.1 Volume

- A escala tem **5 milhões de eventos** e quase 1 GB no raw. Isso ainda cabe
  numa máquina, mas não no ritmo de que o negócio precisa. O mesmo job de
  ETL levou **1.016 s com 2 workers no Glue** (1 driver e 1 executor de
  4 vCPU) para os 5 M de eventos.
- O enunciado pede o dimensionamento para **1 TB por base** (4 TB no raw).
  Pela reta medida no B13 (0,8366 DPU-h por GiB de eventos), processar 1 TB
  de eventos custa ~857 DPU-h, ou seja, **~36 dias numa única DPU**; com os
  produtos, 71 a 107 dias. Uma execução diária só cabe distribuindo o
  trabalho entre dezenas de máquinas (`aws-lab/nuvem.md`, seção 2.4).
- No HDFS, o `events.jsonl` da escala já ocupa **5 blocos de 128 MiB**, com
  3 réplicas cada (conta no fim deste documento).

É o volume projetado, e não o da amostra, que define o problema como Big
Data. A amostra (60 eventos) serve para o contrato e os testes.

### 1.2 Variedade

- **5 bases em 4 formatos:** JSON Lines, JSON em array indentado, Parquet e
  texto puro.
- **Três graus de estrutura:** eventos e features são tabelas com tipos fixos;
  o catálogo de produtos é semiestruturado (documento JSON); avaliações e
  títulos são **texto livre** (1.250.000 avaliações, com média de 39,8
  caracteres).
- A variedade teve custo real: o `products.json` é um array indentado e não
  pode ser lido linha a linha. Com 250.000 produtos, o Spark teria de lê-lo
  como uma unidade só, e por isso o ETL lê o Parquet (B11).
- Cada formato pediu uma ferramenta: MapReduce para o texto dos títulos,
  documentos para o catálogo, Spark para os eventos, léxico para as
  avaliações e scikit-learn para as features.

### 1.3 Veracidade

- **O gerador produz dados limpos.** Medido na amostra e na escala:
  0 `event_id` duplicado, 0 preço inválido, 0 preço negativo. O job de ETL
  da escala mandou **0 de 5.000.000** eventos para a quarentena.
- Por isso, as regras de qualidade foram provadas com sujeira injetada de
  propósito (`sujar_dados.py`, B11). No volume reduzido, **1.026 de 100.176
  linhas (1,02%)** foram para a quarentena, em 11 motivos diferentes, e
  72 linhas vazias foram descartadas com contagem. Nos produtos, 15 de 5.005.
  A conta raw = silver + quarentena fecha nas duas bases.
- **Os dados também têm limites de realismo**, que afetam a confiança nas
  conclusões:
  - só **50 usuários** (`user_id` de 1000 a 1049), cada um com cerca de
    100 mil eventos (mediana de 99.956);
  - um evento por minuto, em sequência exata;
  - o tipo de evento é sorteado com pesos fixos (60,0% `view`, 30,0%
    `add_to_cart`, 10,0% `purchase`), sem jornada de compra (achado do B8).

### 1.4 Valor

- A escala tem **500.338 compras** e **R$ 127.579.287,65** de receita.
- A diferença entre a categoria de maior e a de menor receita é de **2,75%**
  (`casa`: R$ 25.766.547,13; `esporte`: R$ 25.076.682,32). O ranking existe,
  mas as categorias quase não se distinguem.
- No modelo de conversão, a acurácia de 0,9444 na amostra **empata na
  prática** com a linha de base que sempre responde "não converte" (17 de 18
  acertos contra 16 de 18; `analise.md`).

O valor está no pipeline pronto para dados reais (regras, quarentena,
camadas e custo medido), mais do que nas conclusões sobre estes dados
sintéticos.

### 1.5 Por que a velocidade não entra

O gerador cria **um evento por minuto**: 1.440 por dia, 43.830 por mês, em
9,5 anos de `ts`. Esse ritmo não exige processamento em tempo real. O estágio
`stream` processa os eventos como fluxo (micro-batches), porque a arquitetura
deve aceitar dados contínuos, mas os números destes dados não sustentam a
velocidade como característica do problema. Afirmar o contrário seria
inventar uma métrica.

## 2. Estratégia de escalabilidade

**Estratégia: escalar na horizontal (scale-out) com Spark gerenciado (Glue)
lendo do S3, Parquet particionado por mês e, em produção, carga incremental.**

**Por que horizontal:** 1 TB de eventos custaria ~36 dias numa única DPU
(seção 1.1). Uma máquina maior (scale-up) reduz isso, mas tem limite físico e
custo alto, e o trabalho do job (ler, validar, deduplicar e agregar) se
divide bem entre partições. O Spark distribui as partições entre
executores, e o S3 separa o armazenamento do processamento: o cluster só
existe enquanto o job roda.

**Como foi aplicado no projeto:**

| Decisão | Efeito medido |
|---|---|
| Parquet com snappy na silver | a silver de eventos tem 15,1% do tamanho do JSON |
| Partição por `ano_mes` | consulta de um mês no Athena: 194 KB lidos contra 26,7 MB sem partição (137 vezes menos) |
| Glue serverless (sem cluster ligado) | custo só durante a execução: ~US$ 0,64 em toda a nuvem do projeto |
| Mais workers | com 6 workers, a escala levou 300 s e 0,50 DPU-h, contra 1.016 s e 0,56 DPU-h com 2 |

**Trade-offs:**

- **Custo de partida:** cada execução paga ~0,055 DPU-h só para subir (a
  constante *a* do B13). Em volume pequeno, isso domina: o reduzido de
  100 mil eventos levou 117 s.
- **Arquivos pequenos:** 115 partições de ~0,86 MB cada são pequenas demais
  para o Athena. Sem filtro de mês, a tabela particionada teve mediana maior
  que a não particionada (tendência, com 5 execuções).
- **Driver:** com poucos workers, o driver ocupa uma fração grande das DPUs.
- **Assimetria de chaves:** com só 50 usuários, a agregação por `user_id`
  (estágio `rdd`) tem no máximo 50 grupos no fim. Em dados reais, poucos
  clientes muito ativos sobrecarregariam um executor (*data skew*).
- **A maior economia não é técnica:** reprocessar 1 TB por dia custa de
  US$ 22,7 mil a 34,0 mil por mês, e a carga incremental (só os dados novos
  de cada dia) corta esse valor na proporção do volume novo.

**Alternativa considerada:** um cluster EMR fixo, com Spark e HDFS. Ele
favorece consultas frequentes sobre os mesmos dados, mas fica ligado (e
custando) entre as execuções. Para um lote diário, o serverless sobre o S3
custa menos.

## 3. Riscos éticos e de privacidade

**Norma:** Lei Geral de Proteção de Dados, Lei 13.709/2018 (texto consultado
em planalto.gov.br em 2026-12-08).

### 3.1 Dados que exigem cuidado

| Dado | Por que é sensível | Onde aparece |
|---|---|---|
| `user_id` com o histórico de eventos | É **dado pessoal** (art. 5º, I: "informação relacionada a pessoa natural identificada ou identificável"). O id é um código, mas a MercadoFacil tem o cadastro que o liga ao cliente. | `events`, silver, quarentena, `revenue_by_user.csv` (`rdd`), `features` (`user_bucket`) |
| Receita por usuário | Mostra quanto cada cliente gastou. É dado pessoal, e é a saída do estágio `rdd`. | `revenue_by_user.csv` |
| Texto das avaliações | Texto livre. Na amostra, só frases genéricas, mas em dados reais pode ter nome, telefone, endereço ou até **dado sensível** (art. 5º, II), como saúde ("comprei para o meu tratamento"). As avaliações não trazem `user_id`, o que reduz a ligação com o cliente. | `reviews`, estágio `nlp` |
| Linha original na quarentena | Guarda o registro inteiro como chegou, inclusive o `user_id`. | `quarentena/` |

**Pseudonimização não é anonimização.** O `user_id` numérico é um
pseudônimo: a LGPD define pseudonimização como o tratamento em que o dado só
volta a ser associado a um indivíduo "pelo uso de informação adicional
mantida separadamente pelo controlador" (art. 13, §4º). Continua sendo dado
pessoal. Só o dado anonimizado sai da lei (art. 12), e mesmo assim volta a
ser pessoal se a anonimização puder ser revertida "com esforços razoáveis".

**Risco de reidentificação nestes dados:** com 50 usuários e ~100 mil eventos
cada, o padrão de compra de um usuário é praticamente uma impressão digital.
Qualquer saída agregada por usuário (como a do `rdd`) descreve uma pessoa,
não um grupo.

**Risco ético no modelo:** o modelo de conversão usa `user_bucket`
(`user_id % 10`). Se o resultado fosse usado para tratar clientes de forma
diferente (preço, oferta), seria preciso conferir que a decisão não
discrimina grupos (art. 6º, IX, não discriminação). As features atuais não
incluem atributos sensíveis.

### 3.2 Bases legais e princípios

- **Base legal:** os eventos de compra se apoiam na execução de contrato
  (art. 7º, V). A análise de comportamento (visualizações, carrinho, modelo
  de conversão) se apoia no legítimo interesse (art. 7º, IX), que exige
  registro das operações (art. 37) e que os direitos do titular não
  prevaleçam.
- **Princípios aplicados** (art. 6º): finalidade e **necessidade** (I e III):
  tratar só o que a análise usa; **segurança** e prevenção (VII e VIII); não
  discriminação (IX).
- **Direitos do titular** (art. 18): acesso, correção e eliminação, entre
  outros. Num data lake, eliminar um cliente exige apagar também do raw e
  reprocessar, porque silver e gold são derivadas dele.

### 3.3 Medidas: o que foi feito e o que eu faria

**Feito no projeto:**

| Medida | Onde |
|---|---|
| Bucket privado: bloqueio de acesso público, criptografia SSE-S3, ACLs desabilitadas (segurança, art. 46) | `aws-lab/infra/s3.tf`; prints `extra_b` e `extra_b2` |
| Gold **agregada por categoria e mês**, sem `user_id`: é a camada que o painel e o Athena consultam | job de ETL, `REGRAS_SILVER.md` |
| Menor privilégio descrito por ator: os crawlers não leem `raw/` nem `quarentena/` | `aws-lab/nuvem.md`, seção 4 |
| `reviews` e `features` ficam só no raw: nada é tratado sem uso definido (necessidade) | DECISOES, "Camadas" |
| Processamento local sem rede: nenhum dado sai do container | `Dockerfile`, `run.sh` |
| Credenciais fora do repositório e conta mascarada nas evidências | `.gitignore`, `comum.sh` |

**O que eu faria com dados reais** (não implementado):

- Trocar o `user_id` por um **hash com chave secreta** (HMAC) já na silver,
  com a chave guardada fora do lake. Ainda é pseudonimização (continua dado
  pessoal), mas o lake deixa de ter o id do cadastro.
- **Mascarar o texto das avaliações** (e-mails, telefones, documentos) antes
  do `nlp`, ou guardar só os tokens que o léxico usa.
- **Não publicar saídas por usuário:** o `revenue_by_user.csv` ficaria
  restrito, e os relatórios usariam faixas de clientes.
- **Retenção:** S3 Lifecycle para apagar a quarentena depois de auditada e
  limitar o tempo do raw.
- **Registro das operações** (art. 37) e um procedimento de eliminação que
  inclua o raw.

## HDFS: quanto o `events.jsonl` em escala ocupa

### De onde vem o tamanho

O `events.jsonl` em escala não está na amostra; ele foi gerado com o gerador
fornecido, nos parâmetros padrão do modo `escala`:

```bash
docker build -t mercadofacil .           # mesma tag do cabeçalho do Dockerfile
mkdir -p aws-lab/data/escala             # criada pelo usuário: se o Docker criar, o dono é root
docker run --rm --network none --user "$(id -u):$(id -g)" \
  -v "$PWD/aws-lab/data/escala:/saida" mercadofacil \
  python gerar_dados.py --modo escala --seed 42 --formatos events.jsonl --saida /saida
stat -c %s aws-lab/data/escala/events.jsonl   # tamanho em BYTES no disco
```

| Medida | Valor |
|---|---|
| Linhas (eventos) | 5.000.000 |
| Tamanho em disco | **653.947.457 bytes** = 623,65 MiB = 653,95 MB |
| Média por linha | 130,79 bytes |
| Reprodutível? | Sim: duas gerações deram o mesmo arquivo, cada uma em ~48 s (sha256 `fb4e42e5abf2f6815dd36edd9dfd8841d256834f259da7c8c3ef6ad5b2f218f2`) |

O tamanho é lido em **bytes** com `stat` (ou `wc -c`), e não com `len()` de
uma string em Python, que conta caracteres: em UTF-8 um caractere acentuado
ocupa 2 bytes. A estimativa feita antes só com a amostra (128,8 B/linha →
~644 MB) ficou 1,5% abaixo, porque em escala os `product_id` têm 6 dígitos
em vez de 4.

### Interpretação de "128 MB"

O enunciado diz "blocos de 128 MB", que é ambíguo. Adoto **128 MiB =
134.217.728 bytes**, porque esse é o valor padrão real do HDFS: a
propriedade `dfs.blocksize` vale `134217728` no `hdfs-default.xml` do
Hadoop 3. A replicação é `dfs.replication = 3`, também o padrão.

### A conta

```
blocos = teto(tamanho / tamanho_do_bloco)
       = teto(653.947.457 / 134.217.728)
       = teto(4,872) = 5 blocos
         4 blocos cheios de 128 MiB + 1 bloco final de 117.076.545 B (111,65 MiB)

réplicas de bloco = 5 blocos × 3 = 15 blocos guardados no cluster

espaço bruto = tamanho × replicação
             = 653.947.457 B × 3 = 1.961.842.371 B ≈ 1.871 MiB ≈ 1,83 GiB (1,96 GB)
```

**A conta errada**: `5 blocos × 128 MiB × 3 = 1.920 MiB`. Ela supõe que o
último bloco ocupa 128 MiB inteiros, mas no HDFS um bloco ocupa no disco do
DataNode só os bytes que contém. O bloco final tem 111,65 MiB, então a conta
por blocos cheios superestima o espaço em 49 MiB (2,6%). Por isso o espaço
bruto se calcula pelo **tamanho do arquivo × replicação**, e não pelo
número de blocos.

### O que mudaria com a outra interpretação

| | 128 MiB (134.217.728 B) — adotada | 128 MB (128.000.000 B) |
|---|---|---|
| Blocos | **5** (4 cheios + 1 de 111,65 MiB) | **6** (5 cheios + 1 de 13,95 MB) |
| Réplicas de bloco | 15 | 18 |
| Espaço bruto | 1.961.842.371 B | 1.961.842.371 B (igual) |
| Tarefas de map (1 por split; split = bloco, no padrão) | 5 | 6 |

O espaço bruto **não depende** do tamanho do bloco, só da replicação. O
tamanho do bloco muda a quantidade de blocos, de metadados no NameNode e de
tarefas de map.

### O que cada parâmetro garante

- **Tamanho do bloco (128 MiB)**
  - É a unidade de **distribuição e de paralelismo**: cada bloco pode ficar
    num DataNode diferente. O MapReduce cria uma tarefa de map por
    **split**; por padrão o split tem o tamanho do bloco (ajustável por
    `mapreduce.input.fileinputformat.split.minsize`/`maxsize`), o que dá 5
    tarefas aqui, cada uma rodando de preferência no nó onde o bloco está
    (localidade do dado).
  - Blocos grandes mantêm pequeno o número de objetos que o **NameNode**
    guarda em memória. O NameNode guarda só os **metadados** (quais blocos
    formam o arquivo e onde está cada réplica), não os dados.
  - Blocos grandes também tornam o custo de busca no disco desprezível
    perto do tempo de leitura sequencial.
  - Com blocos de 4 KiB, como num sistema de arquivos comum, o mesmo arquivo
    viraria ~160 mil blocos, e o NameNode e o agendador ficariam
    sobrecarregados.
- **Fator de replicação (3)**
  - Garante **tolerância a falhas e disponibilidade**: cada bloco existe em
    3 DataNodes, então o arquivo continua legível mesmo se 2 das 3 réplicas
    de um bloco forem perdidas. Quando um nó cai, o NameNode detecta a falta
    de réplicas e manda recriá-las em outros nós.
  - Na política padrão de posicionamento, uma réplica fica num rack e as
    outras duas num segundo rack, o que resiste também à perda de um rack
    inteiro.
  - Mais réplicas também dão mais opções de nós para rodar o map perto do
    dado.
  - O custo é o **espaço**: o cluster guarda 3 vezes o tamanho do arquivo
    (~1,83 GiB para 624 MiB de dados).

### Linhas que cruzam blocos

O HDFS corta o arquivo por **bytes**, sem respeitar o fim das linhas. No
arquivo real, os 4 limites de bloco caem **todos no meio de um registro**.
Por exemplo, no byte 134.217.728 (fim do bloco 1), o evento
`evt-000001026204` começa num bloco e termina no seguinte. Quem resolve é o
leitor de registros do MapReduce (`LineRecordReader`): a tarefa de cada
split lê além do fim do seu bloco até completar a última linha, e a tarefa do
split seguinte descarta a linha parcial com que o seu bloco começa. Nenhum
evento é perdido nem contado duas vezes. No estágio `wordcount`, os splits
já são feitos por linhas inteiras, com o mesmo efeito.
