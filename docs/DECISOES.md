# Decisões técnicas

> Template. Apague as instruções em itálico e preencha tudo com as **suas**
> escolhas. Cada estágio e cada parte da nuvem precisa de uma entrada.
> Argumentos genéricos ("é a mais usada", "é mais fácil") não pontuam.
> Use fatos dos dados da MercadoFacil: tamanho, formato, cardinalidade,
> distribuição, custo, tempo medido.

## Como preencher uma entrada

| Campo | O que escrever |
|---|---|
| **Problema** | O que o estágio precisa resolver, em uma frase, com o contexto dos dados. |
| **Escolha** | O que você usou (ferramenta, API, técnica ou modelo) e como ficou o desenho. |
| **Alternativas consideradas** | Ao menos uma outra opção real, e o que ela faria diferente. |
| **Por que a escolha** | Argumentos ligados ao problema e aos dados, com números ou testes seus quando possível. |
| **Limitações e riscos** | Onde a sua escolha falha, fica cara ou não escala. |
| **O que mudaria em outro cenário** | Que mudança nos dados ou nos requisitos faria você trocar de escolha. |

### Exemplo de forma (domínio fictício, não faz parte da prova)

> **Problema:** deduplicar 2 milhões de cadastros de clientes de uma rede de
> farmácias que chegam em CSV diário.
> **Escolha:** chave composta de CPF normalizado e data de nascimento, mantendo o registro mais recente.
> **Alternativas consideradas:** comparação aproximada de nomes.
> **Por que a escolha:** 98% dos registros têm CPF válido (medido em 50 mil
> linhas), a chave exata é determinística e roda em uma passada. A comparação aproximada custaria
> comparações quadráticas sem ganho para esses 98%.
> **Limitações e riscos:** os 2% sem CPF não são deduplicados; CPF digitado errado gera duplicata.
> **O que mudaria:** se a proporção sem CPF passasse de 10%, eu avaliaria combinar com comparação aproximada.

---

## Ambiente
- **Problema:** a correção constrói a imagem a partir do `Dockerfile`, sem
  alterá-lo, e executa `./run.sh` **sem rede e sem credenciais AWS**. O
  ambiente precisa ter Python 3.10, JDK 17 e as versões exatas do
  `requirements.txt` (pyspark 3.5.1, pandas 2.2.2, scikit-learn 1.4.2 etc.),
  e gravar cada `--output` como **um único arquivo** sobre a amostra
  (60 eventos, 10 produtos, 15 reviews).
- **Escolha:**
  - Imagem base `python:3.10-slim-bookworm` + `openjdk-17-jdk-headless` (apt):
    o JDK completo, sem interface gráfica, com `JAVA_HOME` apontando para um
    link fixo (`/usr/lib/jvm/java-17`).
  - `pip install -r requirements.txt` sem nenhuma biblioteca extra, seguido de
    `pip check`.
  - Variáveis: `SPARK_LOCAL_IP=127.0.0.1` (Spark sem DNS),
    `PYTHONHASHSEED=0` (hash igual entre os workers Python),
    `PYTHONUNBUFFERED=1` e `PYTHONDONTWRITEBYTECODE=1`.
  - Sem `ENTRYPOINT`; `WORKDIR /app`; o `run.sh` só localiza a raiz e faz
    `exec python3 -m mercadofacil.cli`. A CLI (`argparse`) registra os 11
    estágios e importa cada um sob demanda.
  - SparkSession `local[*]`, UI desligada, fuso `UTC` e
    `spark.sql.shuffle.partitions=4`.
  - Saída gravada pelo Python (`csv`/`json` da biblioteca padrão), a partir
    de resultados já agregados, com gravação atômica (temporário + `rename`).
  - Usuário root (padrão da imagem).
- **Alternativas consideradas:**
  - `python:3.10-slim` (Debian trixie): não tem o pacote do JDK 17 no apt.
  - `eclipse-temurin:17` + Python: exigiria compilar ou instalar o Python
    3.10 à parte, sem a garantia da imagem oficial.
  - `python:3.10` completa: centenas de MB a mais de ferramentas de compilação
    que nenhum estágio usa.
  - `openjdk-17-jre-headless` (só o runtime): basta para o Spark executar e
    ocupa ~77 MB a menos, mas o enunciado pede **JDK** 17 e avisa que um
    ambiente diferente do pedido não pontua. Economizar 77 MB não justifica
    esse risco; um teste confere que o `javac 17` existe na imagem.
  - `coalesce(1)` + renomear o `part-*` do Spark: gera o arquivo único, mas
    exige limpar o diretório temporário e o `_SUCCESS`, e o formato do CSV
    (aspas, número de casas) fica com o Spark.
  - Usuário sem privilégios: mais seguro, mas pode falhar ao gravar nos
    diretórios montados pela correção.
- **Por que a escolha:**
  - A slim-bookworm é a menor combinação que atende às duas versões exigidas
    com pacotes oficiais.
  - Não acrescentar bibliotecas elimina o risco de "ambiente diferente do
    pedido". Consequência assumida: a API (B10) usará o `http.server` da
    biblioteca padrão.
  - O import sob demanda faz `nosql`, `dw`, `viz` e `api` não subirem a JVM.
  - Os resultados agregados da amostra têm poucas linhas, e o Python grava o
    CSV exatamente no formato do contrato (`\n`, UTF-8, 2 casas via
    `f"{x:.2f}"`).
  - Medidas (2026-12-06, WSL2, sem rede): imagem de 661 MB (conteúdo
    compactado; 1,96 GB descompactada), com Python 3.10.22, OpenJDK e
    `javac` 17.0.21.1, sobre `python:3.10-slim-bookworm@sha256:5be5aaecb962…`.
    O build sem cache levou 10 min (3,6 min no apt e 6,1 min no `pip
    install`; a primeira vez levou 17 min, com a rede mais lenta); um rebuild
    que só muda o código leva cerca de 2 s, graças ao cache da camada de
    dependências. A SparkSession sobe e conta 10 linhas em cerca de 6 s; a
    CLI sem Spark responde em cerca de 140 ms.
  - Problema achado no teste sem rede: o hostname do container não resolve, e
    o log4j do Spark imprimia um stack trace de `UnknownHostException` no
    **stdout** a cada sessão (o `SPARK_LOCAL_IP` não evita isso). Variáveis do
    log4j não resolveram; só resolver o nome resolveu. Solução: quando o nome
    não resolve, o `spark.py` cria um arquivo de hosts temporário e o passa à
    JVM (`-Djdk.net.hosts.file`), sem alterar arquivos do sistema. Um teste de
    regressão cobre o caso.
  - `procps` não foi instalado: o Spark só usa o `ps` para uma opção do
    Beeline (cliente do Hive, que não usamos); sem ele, sai uma linha de aviso
    no stderr, sem efeito.
- **Limitações e riscos:**
  - O `collect()` dos resultados para gravar no Python só serve para dados
    agregados; com a saída de milhões de linhas, o driver ficaria sem memória
    (nesse caso, o job da nuvem grava Parquet pelo Spark).
  - A tag `python:3.10-slim-bookworm` é móvel: um rebuild futuro pode trazer
    outro patch do Python 3.10 ou do JDK 17.
  - Root no container amplia o impacto de um código malicioso; aceitável
    porque a imagem só executa este código, sem rede.
- **O que mudaria em outro cenário:**
  - Em produção: fixar a imagem por digest e usar usuário sem privilégios.
  - Com saídas grandes: gravar pelo Spark e só então consolidar o arquivo.
  - Se o enunciado permitisse bibliotecas extras: um framework HTTP para a API.

## wordcount
- **Problema:** contar as palavras dos títulos de produto (`titles.txt`: na
  amostra, 10 títulos, 30 tokens e 14 palavras distintas) seguindo o
  paradigma MapReduce com as etapas explícitas, num container sem Hadoop e
  sem rede, e gravar `word,count` ordenado por `count` desc e `word` asc.
- **Escolha:** MapReduce em Python puro (`estagios/wordcount.py`), com uma
  função por etapa e os tipos que passam entre elas:
  1. `dividir_em_splits`: splits de **linhas inteiras** (4 linhas por split;
     3 splits na amostra);
  2. `mapear`: uma tarefa por split, emitindo `(palavra, 1)` para cada token
     de `str.split()`;
  3. `combinar` (combiner): soma local dentro de cada split;
  4. `embaralhar`: shuffle + sort, ordenando todos os pares por palavra e
     agrupando os valores (como o *sort-merge* do Hadoop);
  5. `reduzir`: **soma** os valores de cada palavra;
  6. `ordenar_resultado`: etapa **posterior** ao MapReduce, com chave única
     `(-count, word)`.
- **Alternativas consideradas:**
  - Spark RDD (`flatMap` + `reduceByKey`): resolveria em duas linhas, mas o
    shuffle e o combiner ficariam escondidos no motor (o `reduceByKey` já
    combina no lado do map), repetiria o tema do estágio `rdd` e gastaria
    ~6 s subindo a JVM para 10 linhas.
  - `mrjob` ou Hadoop Streaming: exigiriam bibliotecas ou um Hadoop fora do
    `requirements.txt`.
  - Maps em paralelo (`ProcessPoolExecutor`): mais fiel ao cluster, mas com
    10 linhas o custo de criar processos supera o ganho, e a ordem dos
    resultados teria de ser controlada.
  - `collections.Counter` direto: correto, mas sem nenhuma etapa do
    paradigma. Ele é usado só como **oráculo** independente nos testes.
- **Por que a escolha:**
  - Cada etapa é uma função testável isoladamente. Um teste de propriedade
    (200 casos gerados, com e sem combiner, splits de 1 a 6 linhas) compara
    o resultado com o `Counter`.
  - Splits por linha reproduzem o efeito do `LineRecordReader` do Hadoop:
    no HDFS o split é um intervalo de bytes e o leitor termina a linha que
    cruza o limite do bloco; aqui nenhuma linha é cortada.
  - O combiner é válido porque a soma é associativa e comutativa. Por isso
    o reducer **soma** os valores (que chegam como somas parciais, ex.:
    `[3, 1, 2]`) em vez de contá-los. Efeito medido na amostra: o map emite
    **30 pares** e só **20** chegam ao shuffle (−33%); sem rede, esse
    número é a medida do tráfego economizado, e aparece no log do estágio.
  - A ordenação por `count` é feita depois do job porque o reducer entrega
    as chaves por palavra. Num cluster, exigiria um segundo job (com `count`
    como chave) ou um único reducer final.
- **Limitações e riscos:**
  - As tarefas de map rodam em sequência num só processo: o código segue o
    paradigma, mas não distribui o trabalho de fato.
  - O shuffle e a ordenação final mantêm todos os pares em memória; serve
    para títulos de produtos, não para um corpus de GB.
  - `word` crescente segue a ordem do Python (code point), não a alfabética
    do português: maiúsculas vêm antes de minúsculas, e `é`/`ã` vêm depois
    de `z`.
  - Pela regra do contrato, pontuação e caixa fazem parte da palavra:
    `tenis`, `Tenis` e `tenis,` são contadas separadamente.
  - A leitura usa `utf-8-sig`: um BOM no início do arquivo é descartado
    (senão grudaria na primeira palavra); para arquivos sem BOM, como a
    amostra, o resultado é idêntico ao de `utf-8`. Quebras `\r\n` também não
    afetam as palavras. Outra codificação (ex.: Latin-1) falharia.
- **O que mudaria em outro cenário:** com o `titles.txt` em escala ou um
  corpus grande, eu usaria Spark (ou Hadoop de fato), com o combiner
  embutido do `reduceByKey` e a ordenação final distribuída
  (`sortBy`), gravando a saída sem passar pelo driver.

## stream
- **Problema:** contar os eventos por `event_type` consumindo o
  `events.jsonl` como **fluxo**, não como lote, num container sem Kafka e
  sem rede, e terminar com o total acumulado (amostra: 60 eventos, 3 tipos;
  40 `view`, 14 `add_to_cart`, 6 `purchase`).
- **Escolha:** Spark Structured Streaming (`estagios/stream.py`):
  - Um **produtor** grava o arquivo em partes de 20 linhas numa pasta de
    chegada temporária. Cada parte faz o papel de um lote de mensagens, com
    mtime crescente (1 s por parte) para preservar a ordem de chegada.
  - `readStream` da fonte `json` de arquivo, com **esquema explícito** e
    `maxFilesPerTrigger=1`. A amostra gera **3 micro-batches**.
  - `groupBy("event_type").count()` em modo **complete**, com trigger
    **`availableNow`** e checkpoint próprio de cada execução.
  - Sink **`foreachBatch`**: cada batch entrega a tabela acumulada, e a última
    vira o CSV.
  - O log mostra o acumulado de cada batch (`view`: 14 → 27 → 40).
  - A ordenação por `event_type` é feita depois da query.
- **Alternativas consideradas:**
  - **Kafka** + Spark: é a arquitetura típica (o Kafka ingere e o Spark
    processa), mas exige um broker, rede e o pacote `spark-sql-kafka`, que
    não estão no container nem no `requirements.txt`.
  - DStream (Spark Streaming antigo): API legada, sem modo complete nem
    `availableNow`.
  - Ler o arquivo direto, num micro-batch só (pasta-mãe com
    `pathGlobFilter`): funciona, mas é um lote disfarçado de fluxo, sem
    estado acumulado entre batches.
  - `maxBytesPerTrigger`: testado, é ignorado pela fonte de arquivo no Spark
    3.5.1 (gera 1 batch).
  - Trigger `once`: consome tudo num batch só e ignora `maxFilesPerTrigger`.
    `processingTime` não termina sozinho.
  - Sinks: o de arquivo recusa o modo complete (só aceita append, porque não
    reescreve arquivos), e o `memory` é feito para depuração.
  - Modo `update`: entregaria por batch só as linhas alteradas, e o total
    teria de ser remontado fora do Spark.
- **Por que a escolha:**
  - Testes no container (Spark 3.5.1, sem rede):
    - `readStream` sem esquema falha ("Schema must be specified");
    - a fonte de arquivo só aceita diretório ("basePath must be a
      directory");
    - agregação em append falha sem watermark.
  - Por isso, o esquema é explícito, o produtor grava numa pasta e o modo é
    complete.
  - O que comprova o fluxo: a `StreamingQuery`, os `batchId` 0–2 com
    `numInputRows` 20/20/20 e o estado que cresce entre batches. Testes
    automáticos conferem isso e conferem que o acumulado do batch *k* é a
    soma das partes 0..*k*, na ordem.
  - O checkpoint é temporário por execução. Um teste mostra que, com o
    checkpoint reaproveitado, a segunda execução lê **0** eventos e a saída
    ficaria vazia.
  - Não há janela nem watermark: a contagem é global, sem recorte de tempo,
    e o estado tem uma linha por `event_type` (3). O watermark só serve para
    fechar janelas e limpar estado, e o `ts` não é usado.
  - **Dados sujos:** a amostra não tem linhas inválidas. No modo
    PERMISSIVE, uma linha com JSON inválido, `event_type` nulo ou sem o
    campo vira o grupo nulo. Ele sai do CSV ("contagem de eventos" = eventos
    com tipo) e aparece no log como aviso, com a quantidade. O FAILFAST
    perderia a contagem inteira por uma linha. Já uma linha com `event_type`
    válido e outro campo de tipo errado (ex.: `"price": "abc"`) **é
    contada**: o Spark 3.5 anula só o campo inválido (resultado parcial),
    com o esquema completo ou reduzido; há teste para esse caso. O esquema
    completo fica porque documenta o contrato do evento.
  - Tempo medido: ~6,8 s por execução no container, dos quais ~2–5 s são da
    JVM. Cada micro-batch extra custa ~0,25 s.
- **Limitações e riscos:**
  - O produtor copia o arquivo inteiro para a pasta de chegada: o I/O dobra,
    e partes de 20 linhas gerariam 250 mil arquivos com os 5 M eventos em
    escala (arquivos pequenos são caros para a fonte). Em escala, as partes
    teriam de ser bem maiores.
  - A ordem entre partes depende do mtime; dentro de uma parte, a ordem não
    importa para a contagem.
  - O log de "eventos lidos" vem do `recentProgress`, que guarda só os
    últimos 100 batches (`spark.sql.streaming.numRecentProgressUpdates`).
    Com milhares de partes, os batches antigos aparecem como "n/d" no log; a
    contagem não é afetada.
  - Um tipo fora do domínio (ex.: `click`) é contado como um tipo novo, sem
    validação de domínio. A validação fica para a camada silver (B11).
- **O que mudaria em outro cenário:**
  - Com eventos chegando de verdade (site, app), eu usaria **Kafka** como
    fonte, com `startingOffsets`, checkpoint persistente (para retomar sem
    reler) e trigger `processingTime` (um micro-batch a cada intervalo fixo,
    sem parar). O trigger `continuous` é outro modo, experimental e de
    latência de ~1 ms, que não aceita agregações, então não serviria para
    esta contagem.
  - Para contar por período (ex.: por hora), usaria `window` sobre o `ts`
    com **watermark** para aceitar eventos atrasados e limpar o estado.

## NoSQL
(mesmos campos)

## RDD
(mesmos campos)

## SQL
(mesmos campos)

## ML
(mesmos campos)

## NLP
(mesmos campos)

## DW
(mesmos campos)

## visualização
(mesmos campos)

## pipeline integrado
(mesmos campos)

## api
(mesmos campos)

## Nuvem (AWS)
Uma entrada para cada decisão abaixo, com os mesmos campos:
- Alternativa ao recurso bloqueado para criar o bucket
- Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- Regras de validação da silver e tratamento dos rejeitados
- Escolha das tabelas gold
- Tipo e número de workers do job
- Organização física dos dados comparada no Athena
