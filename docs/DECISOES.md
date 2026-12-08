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

## Regras de dados sujos (comuns aos estágios)
Uma linha ou um campo ruim nunca some em silêncio: o que fica fora da saída
aparece no log como aviso, com a quantidade e o motivo. As regras são as
mesmas em todos os estágios, e as de normalização ficam num lugar só
(`src/mercadofacil/normalizacao.py`).

| Situação | Regra | Onde vale |
|---|---|---|
| Registro sem chave válida (JSON quebrado, sem `product_id` / `user_id` / `review_id` válido) | Descartado, com contagem no log: sem chave, não há a quem atribuí-lo | `nosql`, `rdd`, `nlp`; no `sql`, produto sem `product_id` não casa com nenhuma compra (aviso no log). No `nlp`, o `review_id` é texto (`"rev-…"`): número, booleano, nulo e texto vazio ou só de espaços são chave inválida. O número **não** é convertido: `5` viraria `"5"`, ficaria antes de `"rev-…"` e colidiria com um `"5"` |
| Campo inválido fora da chave (ex.: `"price": "abc"`) | **Vira `null`**; o registro continua (é contado, é compra). No `sql`, de forma explícita, com `TRY_CAST`. No `ml`, feature nula, infinita, booleana ou em texto não numérico vira `NaN` e a linha continua (a árvore aceita `NaN`). No `nlp`, `text` ausente, nulo ou que não é texto vira texto vazio: a review continua, com `0` tokens e `neu`, e o log conta cada caso em separado (na saída, ela fica igual a um `""` legítimo). No `dw` e no `viz`, `revenue` vazio ou inválido tira a linha do ranking (sem valor não há posição), com aviso; o `0.00` é receita conhecida e entra | `stream`, `nosql`, `rdd`, `sql`, `ml`, `nlp`, `dw`, `viz` |
| Preço nulo numa soma | Não soma (semântica do `SUM` do SQL). Se todas as compras de um usuário ou de uma categoria estiverem sem preço, a linha **continua** na saída com a receita **conhecida**, `0.00`, e o log avisa: o contrato define quem entra ("ao menos uma compra") | `rdd`, `sql` |
| Campo de agrupamento nulo ou vazio (`event_type`, `category`) | Fica fora da saída, com aviso | `stream` (`NULLIF(event_type, '')`), `nosql`, `sql`, `dw`, `viz` (`category` vazia) |
| Chave duplicada (`product_id` no catálogo, `review_id`) | Fica o primeiro registro, com aviso | `nosql`, `sql`, `nlp`. **Exceção:** no `ml`, `event_id` repetido é **mantido**, com aviso (deduplicar mudaria a divisão treino/teste). **Exceção:** no `dw` e na `api`, `category` repetida em `revenue_by_category.csv` tem as receitas **somadas** (a receita é aditiva; duas linhas são lidas como somas parciais), com aviso: os dois estágios leem o mesmo arquivo e precisam mostrar a mesma receita. No `viz`, cada linha é uma posição do ranking: fica a de menor `rank` (no empate, a primeira do arquivo) |
| Identificador em texto (`"2000"`) | Normalizado para inteiro; `"2000.5"`, `"2000.0"` e `true` são inválidos | `nosql`, `rdd` |
| Preço em texto (`"99.90"`) | Normalizado para float se for literal decimal; `"1_000"`, `"nan"` e `"inf"` são inválidos | `nosql`, `rdd`; no `ml`, a mesma regra vale para as três features; no `dw` e no `viz`, a mesma regra vale para `revenue` |
| Rótulo do `ml` (`converteu`) nulo ou fora de {0, 1} | **O estágio falha** (código 1), com a contagem na mensagem. `"1"` e `1.0` viram `1`; `true`, `3` e `"sim"` são inválidos. Não há como descartar nem corrigir a linha sem mudar a divisão | `ml` |
| Linha vazia no JSONL | Ignorada: não é um registro | `stream`, `rdd`, `nlp` |
| BOM (`\ufeff`) no início do arquivo | Lido com `utf-8-sig`: o BOM não cola no primeiro campo (no CSV, cairia no nome da coluna `category`) | `wordcount`, `nlp`, `dw`, `viz` |
| Soma das receitas ≤ 0 no `viz` | A participação não tem sentido: `pct_share = 0.00` em todas as linhas, com aviso. Com soma > 0 e alguma receita negativa, vale a fórmula do contrato (pode passar de 100 ou ficar negativa), com aviso | `viz` |
| Campo inválido nos arquivos da `api` (`revenue` ou `pct_share` sem 2 casas, `rank` não inteiro, cabeçalho errado, JSON malformado) | **A API não sobe** (código 1, antes de abrir a porta), com o arquivo e a linha na mensagem. Diferente dos estágios: esses 4 arquivos são saídas de outros estágios com formato fixo, e um campo fora dele indica entrada errada, não dado sujo da fonte; responder com um valor nulo esconderia o erro de quem consulta (`docs/api.md`, "Inicialização") | `api` |
| Domínio do preço (negativo, mais de 2 casas) | **Não validado nos estágios**: a normalização só converte o tipo. Na **silver** (job de ETL), preço ≥ 0 (o 0 é válido) e no máximo 2 casas no valor; negativo vai para a quarentena com `PRECO_NEGATIVO`, mais de 2 casas com `PRECO_MAIS_DE_2_CASAS` (`aws-lab/REGRAS_SILVER.md`) | silver; nos estágios, nenhum; no `dw`, receita negativa entra no ranking como está, com aviso |
| Silver × `sql` (preço inválido, linha que não é JSON etc.) | O `sql` transforma o campo inválido em nulo e mantém a compra; a silver **recusa a linha** e a manda para a quarentena com motivo (o contrato da silver pede validação com quarentena). A gold aplica a regra de cálculo do `sql` sobre a silver: com entrada limpa as duas são iguais (testado); com entrada suja, a diferença são exatamente as compras na quarentena | job de ETL × `sql` |

No `ml`, o critério é outro: **nenhuma regra muda quais linhas entram no
`train_test_split`**. Corrigir um valor (virar `NaN`) é permitido; descartar
ou deduplicar linhas não, porque mudaria a divisão e deixaria a acurácia
incomparável sem aviso. Quando só descartar resolveria (rótulo), o estágio falha.

A quarentena com motivo por linha fica na camada silver (job de ETL). A
silver **não** padroniza caixa nem espaços do `event_type`: o `sql` compara
`'purchase'` exato, e "recuperar" um `PURCHASE` faria a gold contar uma compra
que o `sql` não conta; o valor fora do domínio vai para a quarentena. O `nlp`
também compara o token cru com o léxico, sem normalizar (ver a seção NLP).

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
    pedido". Consequência assumida: a API (B10) usa o servidor HTTP da
    biblioteca padrão (`ThreadingHTTPServer`).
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
  - **Estágios com Spark não rodam com `--user <uid>` de um UID fora do
    `/etc/passwd` da imagem** (medido no B9). Primeiro falha o Ivy
    (`basedir must be absolute: ?/.ivy2/local`); contornado com
    `spark.jars.ivy`, falha em seguida o login do Hadoop (`invalid null input:
    name`), porque o `UnixLoginModule` da JVM roda antes de o Hadoop ler o
    `HADOOP_USER_NAME`. A correção exigiria mexer no `Dockerfile` (nss_wrapper
    ou `/etc/passwd` gravável); não foi feita porque o corretor executa como
    root, caso em que tudo funciona. Os comandos documentados com `--user`
    só rodam o gerador, sem Spark.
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
    campo vira o grupo nulo; um `event_type` vazio (`""`) também, por
    `NULLIF(event_type, '')`, com a mesma regra do `nosql` e do `sql`
    (corrigido no B6; antes, `""` era contado como um tipo). Ele sai do CSV ("contagem de eventos" = eventos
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
    validação de domínio, como pede o contrato do estágio. A validação de
    domínio ficou na silver (B11): lá, `click` vai para a quarentena com
    `EVENT_TYPE_FORA_DO_DOMINIO`.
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
- **Problema:**
  - Modelar o catálogo (`products.json`: na amostra, 10 produtos e 3
    categorias; em escala, 250 mil produtos) num modelo NoSQL e contar os
    produtos por categoria como consulta desse modelo.
  - Ter um *parser* e um *printer* com `parse(print(parse(x))) == parse(x)`,
    normalizando `product_id` para `int` e `price` para `float` e mantendo a
    ordem `product_id, category, brand, price, title`.
  - Tudo sem servidor de banco e sem rede.
- **Escolha:** modelo de **documentos**, como antecipado no `planejamento.md`
  (§4).
  - `documentos.py` é uma coleção em memória: índice único sobre a chave
    (`_id` = `product_id`), `inserir` (rejeita duplicata), `buscar(filtro)` e
    `agregar(pipeline)`.
  - O pipeline é interpretado estágio a estágio (`$match` com igualdade,
    `$ne`, `$nin` e `$exists`; `$group` com `$sum`; `$sort`). Um operador
    desconhecido gera erro em vez de ser ignorado.
  - A consulta é um dado, o mesmo pipeline que rodaria num MongoDB:
    `[{$match: {category: {$nin: [null, ""]}}}, {$group: {_id: "$category",
    quantidade: {$sum: 1}}}, {$sort: {_id: 1}}]`.
  - O `$sort` fica para a consulta ser igual à do MongoDB, mas quem garante
    a ordem do `catalog_query.json` é o `escrever_json` (`sort_keys`). As
    duas ordens coincidem (code point), e trocar o `$sort` para `-1` não
    muda o arquivo (há teste para isso).
  - `parse(texto) → list[dict]` e `imprimir(list) → str`. O printer é
    `json.dumps(indent=2, ensure_ascii=False)` + `\n`, sem `sort_keys` e sem
    arredondar o `price`.
- **Alternativas consideradas:**

  | Modelo | Como ficaria o catálogo | "Produtos por categoria" |
  |---|---|---|
  | Chave-valor (Redis) | `produto:2000 → objeto` | Sem consulta por valor: é preciso percorrer todas as chaves ou manter à mão um contador por categoria (`INCR`), atualizado em toda escrita |
  | **Documentos (MongoDB)** | um documento por produto, igual ao JSON | Natural: `$group` por `category`, com índice secundário se precisar |
  | Colunar (Cassandra) | tabela modelada pela consulta, com `category` como chave de partição | Exige uma tabela só para essa pergunta, ou um `COUNT` que varre todas as partições |
  | Grafo (Neo4j) | nós `Produto` e `Categoria`, aresta `PERTENCE_A` | É o grau do nó `Categoria`, mas é excessivo: os produtos não se relacionam entre si |

  - MongoDB, mongomock ou Redis de verdade: fora do `requirements.txt` e sem
    servidor no container.
  - `sqlite3` (já vem no Python): é **relacional** (esquema fixo, SQL),
    trocaria o tema da tarefa e repetiria o estágio `sql`.
  - `collections.Counter`: dá o mesmo número, mas não é uma consulta em
    nenhum modelo de dados; é usado só como **oráculo** nos testes.
- **Por que a escolha:**
  - O catálogo já é um array de documentos JSON semiestruturados, e a
    pergunta agrupa por um atributo: o documento casa com o dado e com a
    consulta, sem modelar a tabela em função da pergunta.
  - Testes: 63, sendo 300 catálogos gerados pelo `hypothesis` com
    `derandomize=True`: com o `hypothesis==6.168.0` fixado, toda execução
    gera os mesmos catálogos. Medidos nesse teste (repetível): 1.060
    produtos brutos, 783 mantidos e 277 rejeitados por chave inválida; 326
    campos anulados; 445 produtos com campos extras; 432 com `product_id` em
    texto e 182 com `price` em texto; 225 catálogos com acentos ou emojis;
    além de JSON com indentação e separadores variados. Os testes comparam a
    igualdade **e** a ordem das chaves, que o `==` de dicts ignora.
  - **Por que a propriedade tem essa forma:** `print(parse(x)) == x` é falso
    para entradas legítimas (espaços, ordem de campos, `"2000"` × `2000`,
    `100` × `100.0`). A forma do contrato garante que, depois da primeira
    normalização, imprimir e reler não altera nada. Para o arquivo canônico
    da amostra, até `imprimir(parse(x)) == x` vale byte a byte, porque o
    printer usa o mesmo formato do gerador.
  - **Floats:** o printer não arredonda. O `repr` do float é a menor string
    que volta exatamente ao mesmo valor; com 2 casas, `0.125` viraria `0.12`
    e a propriedade quebraria.
  - **Normalização:**
    - `product_id`: `"2000"` e `2000.0` viram `2000`; `"2000.5"`, `"2000.0"`,
      `true` e `"abc"` são inválidos (`bool` é testado antes de `int`).
    - `price`: `100` vira `100.0` e `"99.90"` vira `99.9`. Em texto, só vale
      um literal decimal: `"abc"`, `"1_000"`, `"nan"` e `"inf"` (que o
      `float()` do Python aceitaria) são inválidos, assim como `true`, NaN e
      infinito.
  - **Campo inválido × produto inválido (coerente com o `stream`):**
    - Um `price`, `category`, `brand` ou `title` inválido **vira `null`**, e
      o produto **continua no catálogo e na contagem**. O log registra a
      posição, o campo e o motivo. É a mesma decisão do B4, onde o evento
      com `price` de tipo errado é contado: um preço ruim não muda a
      categoria do produto.
    - Uma `category` de tipo errado (ex.: `123`) vira `null` e cai em "sem
      categoria", como o `event_type` inválido do `stream` cai no grupo nulo.
    - Só é **rejeitado inteiro** o produto sem chave válida (não é objeto,
      não tem `product_id` ou o `product_id` é inválido): sem `_id`, não há
      documento. Ele sai com a posição e o motivo no log, sem derrubar o
      arquivo.
    - A propriedade continua valendo para qualquer array JSON: o campo já
      sai do primeiro `parse` como `null`, e `null` volta `null`.
    - Erro estrutural (não é JSON, não é array, `NaN` literal) falha o
      estágio com código 1.
  - **Chave duplicada:** rejeitada, como o `DuplicateKeyError` do MongoDB.
    Fica o primeiro, e o duplicado vai para o log. Sobrescrever ou duplicar
    mudaria a contagem em silêncio.
  - **Categoria nula, ausente ou vazia (`""`):** o documento é guardado,
    mas o `$match` o deixa fora da contagem, com aviso e a quantidade no
    log. Uma chave vazia no JSON de saída não diria nada sobre a categoria.
    A regra fica na consulta, não no dado: o documento continua como veio.
  - **Campos:** os 5 fixos vêm em ordem; os extras (ex.: `stock`) são
    mantidos depois deles; um campo que falta vira `null`, exceto o
    `product_id`, que é a chave.
  - Tempo: ~0,2 s por execução, sem JVM.
- **Limitações e riscos:**
  - A coleção vive só na memória do processo: não persiste, não tem
    concorrência nem índices secundários, e a agregação percorre todos os
    documentos. Serve para 10 produtos ou para os 250 mil em escala, não
    para um catálogo que não caiba na memória.
  - Só os operadores usados foram implementados.
  - As comparações seguem a semântica do Python, não a do BSON: `True == 1`
    (um filtro `{x: 1}` casaria com `x: true`, o que o MongoDB não faz) e um
    `$sort` sobre tipos misturados levanta `TypeError` em vez de usar a
    ordem entre tipos do MongoDB. Nenhum dos dois afeta este estágio.
  - O `product_id` em texto precisa ser um inteiro literal: `"2000.0"` é
    recusado, embora o número `2000.0` seja aceito. O número costuma vir de
    um serializador que grava inteiros como float; o texto é ambíguo.
  - Uma categoria só com espaços (`" "`) é contada como categoria. A silver
    (B11) também a aceita, com a mesma regra do `sql` (só `""` e nulo vão para
    a quarentena, com `CATEGORIA_AUSENTE`).
  - Categorias que diferem só na caixa (`moda` × `Moda`) são contadas
    separadamente. Nenhuma camada padroniza texto: a silver (B11) decidiu
    não padronizar caixa nem espaços, para não contar o que o `sql` não
    conta (seção "Regras de dados sujos").
  - A ordem das chaves do `catalog_query.json` é por code point (`Moda`
    vem antes de `livros`).
- **O que mudaria em outro cenário:** com o catálogo como fonte de uma
  aplicação, eu usaria um MongoDB de verdade, com índice em `category`
  (`createIndex({category: 1})`), o mesmo pipeline em `aggregate()` e uma
  validação de esquema (`$jsonSchema`) no lugar da normalização em Python.

## RDD
- **Problema:** somar o `price` das compras de cada usuário a partir do
  `events.jsonl` (60 eventos na amostra; 5 M eventos e 624 MiB em escala,
  com 500.338 compras de só **50 usuários**), usando a API de baixo nível
  do Spark, com transformações e ações explícitas.
- **Escolha:** cadeia de RDD, sem DataFrame:
  `textFile → map(interpretar_linha) → filter(é compra) → map((user_id, price))
  → reduceByKey(somar_ignorando_nulos) → sortByKey(numPartitions=1) → collect`.
  - A linhagem (`toDebugString`) vai para o log antes da ação e mostra o
    `ShuffledRDD` criado pelo `reduceByKey`.
  - A soma é em `float`, e o arredondamento acontece uma vez, na saída
    (`formatar_2casas`, o `f"{x:.2f}"` do contrato).
  - Acumuladores do Spark contam as linhas sujas durante a própria ação,
    sem uma segunda leitura do arquivo.
- **Alternativas consideradas:**
  - `groupByKey` + soma: mesmo resultado, mas manda **todos** os preços
    pelo shuffle (500.338 pares em escala) e monta a lista de cada usuário
    na memória antes de somar.
  - `sortByKey()` padrão: **não é totalmente lazy**. Medido com o
    `statusTracker`: dispara **2 jobs** já na chamada, para amostrar as
    faixas de chave. Com `numPartitions=1`, a cadeia dispara **0 jobs**
    até o `collect` e **1 job** nele (há teste para isso).
  - Ordenar no Python depois do `collect`: funcionaria, mas tiraria do RDD
    uma etapa que o Spark faz.
  - `Decimal` na soma: exato, mas sem ganho aqui (ver "Por que").
  - DataFrame ou `spark.read.json`: proibidos pelo contrato.
  - **Usuário só com compras sem preço: excluir × `0.00`.** O `SUM` do SQL
    devolve `NULL` nesse caso, e o `groupby().sum()` do pandas devolve
    `0.0`: duas ferramentas "com a mesma regra" discordam. Excluir o
    usuário seria uma regra minha, fora do contrato, que define quem entra
    ("somente usuários com ao menos uma compra"), e esconderia uma compra
    que existiu. Com `0.00`, a saída diz "receita **conhecida**", coerente
    com "preço nulo não soma", e o log avisa quantos usuários estão nessa
    situação e quais. Escolhi `0.00`; a mesma regra vale no `sql`.
- **Por que a escolha:**
  - `reduceByKey` soma dentro de cada partição **antes** do shuffle: é o
    combiner do `wordcount` (B3), e vale pelo mesmo motivo (a soma é
    associativa e comutativa). Em escala, pelo shuffle passam no máximo
    20 partições × 50 usuários = 1.000 pares, contra 500.338 do
    `groupByKey`. **Medição honesta:** em modo local, com os dados em
    cache, os dois levaram o mesmo tempo (1,5 s × 1,4 s); o ganho está no
    volume que, num cluster, atravessaria a rede.
  - `collect` é seguro: só o resultado agregado vem ao driver (6 linhas na
    amostra, 50 em escala).
  - O `user_id` é inteiro na chave, então o `sortByKey` ordena
    numericamente (999 antes de 1000; em texto seria o contrário).
  - **Premissa:** preços com no máximo 2 casas (o gerador faz
    `round(..., 2)`). Valendo a premissa, a soma exata em decimal também
    tem 2 casas, nunca cai num empate `.xx5`, e o erro da soma em float
    (~1e-10) não chega a 0,005: o valor com 2 casas não muda. Teste:
    `0.1 + 0.2` sai `0.30`. **Se a premissa cair** (preço com 3 casas), uma
    soma pode cair exatamente num `.xx5`, e aí a ordem das parcelas
    decidiria o arredondamento. Por isso a regra de domínio do preço ficou
    na silver (B11), que manda preço negativo e com mais de 2 casas para a
    quarentena; no estágio, ela continua sem validação.
  - **Particionamento:** um teste soma 3.000 compras com 1 partição e
    redistribuídas em 7. As somas brutas diferem nos 5 usuários (ex.:
    `142742.4900000001` × `142742.49`), e as formatadas são iguais.
  - Dados sujos: as regras da seção "Regras de dados sujos". Compra sem
    `user_id` válido é descartada; compra com preço nulo ou inválido
    continua compra, mas não soma (`somar_ignorando_nulos` tem a semântica
    do `SUM`); usuário só com compras sem preço aparece com `0.00`, com
    aviso.
    `"Purchase"` (outra caixa) não é compra.
  - Tempo medido no container: ~5 s na amostra (quase tudo é a subida da
    JVM) e **11 s** em escala (5 M eventos, 20 partições).
  - Testes: 21, incluindo a comparação com um oráculo em pandas (com o
    formato de 2 casas lido da saída do estágio), o teste de lazy
    evaluation, a leitura do código-fonte (nenhuma API de DataFrame ou
    SQL), o de particionamento acima e o de execuções repetidas, que
    gravam o mesmo arquivo byte a byte.
- **Limitações e riscos:**
  - Os acumuladores podem contar em dobro se uma tarefa for reexecutada
    (falha de executor); em modo local, sem falhas, a contagem é exata.
    Eles só alimentam o log, nunca a receita.
  - `numPartitions=1` no `sortByKey` concentra a saída numa partição. Com
    milhões de usuários, o `collect` também deixaria de ser seguro, e a
    saída teria de ser gravada pelos executores (`saveAsTextFile`).
  - Os workers Python importam as funções deste pacote pelo nome. Por isso
    `spark.py` põe a pasta `src/` no `PYTHONPATH` antes de criar a sessão
    (o `run.sh` já o fazia; o pytest, não).
- **O que mudaria em outro cenário:** num cluster com muitos usuários,
  `sortByKey` com várias partições e `saveAsTextFile` no lugar do
  `collect`; e, sem a exigência do contrato, um DataFrame, que o Catalyst
  otimizaria sozinho.

## SQL
- **Problema:** somar o `price` das compras por categoria, juntando
  `events.parquet` (60 eventos na amostra) e `products.parquet` (10
  produtos) por `product_id`, com a API estruturada do Spark e a agregação
  **em SQL**. A saída alimenta o `dw` (B8).
- **Escolha:** `spark.read.parquet` dos dois arquivos →
  `createOrReplaceTempView("events" / "products")` → uma consulta
  `spark.sql`, guardada como constante no topo do módulo
  (`CONSULTA_RECEITA_POR_CATEGORIA`):
  `JOIN` por `product_id`, `WHERE event_type = 'purchase'`, `GROUP BY
  category`, `COALESCE(SUM(TRY_CAST(price AS DOUBLE)), 0)` e
  `ORDER BY category`. A API de DataFrame aparece só na leitura.
- **Alternativas consideradas:**
  - `groupBy().agg()` na API de DataFrame: o contrato pede SQL. Um teste lê
    a árvore sintática do módulo e recusa `groupBy`, `agg`, `join`,
    `orderBy`, `sum`, `where` e `filter` em DataFrame.
  - `LEFT JOIN` com uma categoria "desconhecida" no CSV: o contrato agrupa
    por `products.category`; uma categoria inventada passaria para o `dw`.
    Compras de produto fora do catálogo ficam fora, mas são contadas no
    log por uma consulta de diagnóstico, também em SQL.
  - `ROUND(SUM(price), 2)` no SQL: o `ROUND` do Spark é *half-up* e o
    `f"{x:.2f}"` do contrato é *half-even*; arredondar em dois lugares
    abriria espaço para divergência. O arredondamento fica só no
    `formatar_2casas`.
  - Ignorar duplicatas no catálogo: um `product_id` repetido duplicaria a
    receita no join, sem nenhum aviso.
  - `SUM(price)` direto, sem `TRY_CAST`: com um `price` em texto no
    parquet, o resultado dependeria do cast implícito. Medido no container:
    no PySpark 3.5.1 o `spark.sql.ansi.enabled` vem `false`, e o `SUM` sobre
    texto converte `"10.5"` e transforma `"abc"` em `null`; com o ANSI
    ligado (o padrão do Spark 4), a mesma consulta **dá erro**. O
    `TRY_CAST` dá o mesmo resultado nos dois modos, e há um teste para
    cada modo.
  - `HAVING SUM(price) IS NOT NULL` (excluir a categoria só com compras
    sem preço): descartado pelo mesmo motivo do usuário no `rdd`; a
    categoria aparece com `0.00` (`COALESCE`).
- **Por que a escolha:**
  - **Duplicata no catálogo:** uma CTE (`produtos_unicos`) mantém a
    primeira linha do arquivo com `ROW_NUMBER() OVER (PARTITION BY
    product_id ORDER BY _ordem)`, como a chave duplicada do `nosql`. A
    `_ordem` vem do `monotonically_increasing_id`, que cresce com a
    partição e com a linha.
  - **Join:** o `EXPLAIN` da consulta (também em SQL) mostra um
    `BroadcastHashJoin`: o catálogo é pequeno (4 KB na amostra) e vai
    inteiro para cada executor, sem shuffle do lado dos eventos. O log
    registra a estratégia escolhida.
  - **Ordem:** o `ORDER BY` de texto do Spark compara bytes UTF-8, a mesma
    ordem de code point do `sorted()` do Python (`Zeta` < `moda` <
    `ágape`). Há teste com essas três categorias.
  - **Dados sujos:** as regras da seção "Regras de dados sujos": categoria
    nula ou vazia fica fora; preço nulo ou inválido não soma; categoria
    só com compras sem preço aparece com `0.00`; tudo com aviso no log. O
    diagnóstico conta as duplicatas com `COUNT(product_id) -
    COUNT(DISTINCT product_id)`: o `COUNT(DISTINCT)` ignora `NULL`, e a
    forma com `COUNT(*)` contaria cada produto sem `product_id` como
    duplicata. Os produtos sem `product_id` têm um aviso próprio.
  - **Consistência entre estágios:** na amostra, todo produto comprado está
    no catálogo, então a receita total do `sql` (1.816,26) é igual à do
    `rdd`. Há teste para isso.
  - Tempo medido no container: ~8 s na amostra (subida da JVM, leitura dos
    parquet e três consultas: `EXPLAIN`, receita e diagnóstico).
  - Testes: 10, incluindo o oráculo em pandas, um catálogo sujo com
    duplicata, produtos sem `product_id`, órfão, categoria nula e vazia e
    preços nulos, e o `price` em texto com o ANSI ligado e desligado.
- **Limitações e riscos:**
  - A consulta de diagnóstico relê os dados: em escala, é uma segunda
    passada só para o log.
  - A primeira linha do arquivo depende da ordem de leitura do parquet;
    com vários arquivos de catálogo, "a primeira" deixaria de ter sentido.
  - A entrada precisa ser um diretório (contrato); um arquivo devolve
    código 1 com mensagem.
  - Em escala (5 M eventos, `events.parquet` de 89 MB e catálogo de
    250 mil produtos em 2,5 MB, gerados no B8): ~11 s no container, e o
    `EXPLAIN` continua mostrando `BroadcastHashJoin`. O Spark decide pela
    estimativa de tamanho do lado do catálogo, e não pelo tamanho do
    arquivo; não medi essa estimativa.
- **O que mudaria em outro cenário:** com um catálogo grande, o join
  deixaria de ser broadcast (o limite padrão é 10 MB) e viraria
  `SortMergeJoin`, com shuffle dos dois lados; a deduplicação passaria
  para a camada silver, e a consulta leria o catálogo já limpo.

## ML
- **Problema:** prever `converteu` a partir de `price`, `price_ratio` e
  `user_bucket` (60 linhas na amostra, 54 com `0` e 6 com `1`) e reportar a
  acurácia no teste. O contrato fixa a configuração, então o resultado só
  é comparável com o da correção se as **mesmas linhas, na mesma ordem**,
  chegarem ao `train_test_split`.
- **Escolha:** pandas + scikit-learn num processo só, sem Spark
  (`estagios/ml.py`). `pd.read_parquet` lê só as colunas usadas, na ordem
  física do arquivo. X é montado a partir da constante `FEATURES`, na ordem
  do contrato, e o estágio chama `train_test_split(test_size=0.3,
  random_state=42, shuffle=True)` e `DecisionTreeClassifier(random_state=42)`.
  A saída é `float(round(accuracy_score(...), 4))`, gravada pelo
  `escrever_json`. Não usa o `formatar_2casas`: a acurácia é uma proporção
  de 0 a 1 com 4 casas, e não um valor monetário ou percentual.
- **Alternativas consideradas:**
  - **MLlib** (o Spark dos labs): outro algoritmo de árvore e outra
    divisão, então o resultado não seria comparável. O contrato pede o
    scikit-learn.
  - **Spark só para ler o Parquet** e depois `toPandas()`: o treino
    continuaria num processo só. A JVM só somaria tempo: o `sql`, com
    Spark, leva ~8 s na amostra, e o `ml` leva ~1,1 s, quase todo na
    importação das bibliotecas (~1,1 s medidos só para os `import`).
  - **Descartar ou preencher linhas sujas** (média, zero): as duas opções
    mudam a divisão. Medido na amostra: tirar uma linha antes da divisão
    leva a acurácia de 0,9444 a 0,8889. Ver o critério na seção "Regras
    de dados sujos".
  - **Ordenar a entrada por `event_id`**: na amostra não muda nada (o
    gerador já grava ordenado), mas com outra entrada o estágio se
    afastaria do contrato. Inverter a ordem das linhas leva a acurácia a
    0,8333.
  - **Aceitar um diretório de `part-*`** como `features.parquet`: não
    verifiquei se a ordem de leitura de vários arquivos é garantida, e a
    ordem decide a divisão. O estágio recusa esse caso (código 1). Aceita
    o arquivo ou o diretório que **contém** o arquivo, como `nosql` e
    `rdd`.
- **Por que a escolha:**
  - **Dados sujos sem mudar as linhas:** a árvore do scikit-learn 1.4.2
    aceita `NaN` nas features (suporte nativo desde a 1.3, com o
    `splitter="best"` padrão). Testei na imagem: o `fit` com `NaN` roda, e
    o com infinito dá erro (`Input X contains infinity`). Por isso
    infinito, texto não numérico e booleano viram `NaN` (regra do preço
    em texto, `normalizacao.normalizar_preco`), e a linha continua.
  - **Rótulo:** o scikit-learn recusa `NaN` no `y`, mas **aceita** um `3`
    sem aviso e treina com 3 classes. Nos dois casos o estágio falha com a
    contagem: descartar a linha deixaria a acurácia incomparável sem
    ninguém perceber, e o código 1 torna o problema visível.
  - **Linha de base no log:** o teste tem 18 linhas com 2 positivas. O
    modelo acerta 17 e a linha de base "sempre 0" acerta 16. O log
    registra os dois números, porque a acurácia sozinha esconde o
    desbalanceamento (análise em `docs/analise.md`).
  - **`event_type_idx` fora das features:** ela é o próprio rótulo
    codificado de outra forma (vazamento). Um teste mostra que, com ela,
    a acurácia vai a 1,0. A explicação fica em `docs/analise.md`.
  - **Testes (18):**
    - Oráculo com o código do contrato escrito à parte, na amostra
      (arquivo e diretório).
    - Espiões que conferem as colunas e os parâmetros que chegam ao
      `train_test_split` e à árvore.
    - Ordem das linhas preservada, diretório de `part-*` e coluna ausente.
    - Features sujas, duplicatas, quatro tipos de rótulo inválido,
      rótulo em texto e float, poucas linhas e uma classe só.
    - Linha de base no log e evidência do vazamento.
    - O `round(x, 4)` do contrato: na 1.4.2 o `accuracy_score` devolve
      `float` do Python, então vale o `round` do Python. Um teste trava essa
      premissa, porque o `round` de um `numpy.float64` usa outro algoritmo e
      diverge em frações como 1/160 (0,0063 contra 0,0062). Medi 1.023
      frações k/n com n ≤ 3.000 em que os dois diferem.
    - Duas mutações conferidas: trocar a ordem das features e ordenar a
      entrada fazem os testes falharem.
- **Limitações e riscos:**
  - **Memória de uma máquina:** o scikit-learn carrega tudo em memória. Em
    escala, o limite é a RAM do container, e não o cluster. Medido com os
    5 M de linhas (`features.parquet` de 48 MB): ~40 s e pico de 2,4 GiB.
    A árvore sem limite de profundidade chega a 644.969 folhas. Numa estimativa
    linear, com 10× mais linhas a memória passaria da RAM desta máquina
    (11 GiB).
  - **Comparabilidade:** o estágio só é comparável com a correção se a
    entrada for o mesmo arquivo, na mesma ordem. O código é determinístico,
    mas não protege contra uma entrada reordenada antes de chegar a ele.
  - **Amostra pequena:** com 18 linhas no teste, um único exemplo separa o
    modelo da linha de base, e a ordem muda a acurácia em 0,11. Na amostra,
    o número não sustenta uma conclusão sobre a qualidade do modelo.
  - **`NaN` muda o modelo:** manter a linha preserva a divisão, mas a
    árvore decide para que lado vai o `NaN`. O resultado com dados sujos
    não é igual ao de dados limpos, só é comparável com quem aplicar a
    mesma regra.
- **O que mudaria em outro cenário:**
  - **Dados maiores que a memória:** se o contrato permitisse, eu usaria o
    MLlib (`DecisionTreeClassifier` do `pyspark.ml`), aceitando outro
    resultado.
  - **Entrada gerada pelo Spark** (diretório de `part-*`): eu ordenaria
    por uma chave estável (`event_id`) **e** documentaria que isso troca a
    comparabilidade com a ordem física pela reprodutibilidade.
  - **Métrica livre:** reportaria F1 e recall da classe 1, que mostram o
    desbalanceamento escondido pela acurácia.

## NLP
- **Problema:** para cada review de `reviews.jsonl` (15 na amostra, com 7
  textos distintos), contar os tokens de `text` e classificar o sentimento
  pelo léxico do contrato. A saída é ordenada por `review_id` e alimenta o
  `sentiment_counts` do pipeline (B9).
- **Escolha:** Python puro, linha a linha (`estagios/nlp.py`).
  - **Tokens:** `str.split()`, que separa por qualquer espaço em branco.
  - **Léxico:** dois `frozenset` copiados do README.
  - **Casamento:** **exato**, do mesmo token que é contado, sem normalizar
    caixa, acento ou pontuação.
  - **Ordenação:** `sorted` por `review_id`, como texto.
  - **Saída:** pelo `escrever_csv`.
  - **Pipeline:** `contar_sentimentos` devolve as 3 chaves sempre, para
    ser reaproveitado no B9.
- **Alternativas consideradas:**
  - **`split(" ")`:** com `" a  b\t c\n"`, dá `['', 'a', '', 'b\t', 'c\n']`.
    Cria tokens vazios e não separa tab nem quebra de linha, e o contrato
    diz "espaço em branco". O `split()` é a mesma escolha do `wordcount` (B3).
  - **Regex `\w+`:** separaria `"bem,"` em `bem` e mudaria a contagem de
    tokens, que o contrato define pelo espaço em branco.
  - **Normalizar o token antes de casar** (`casefold`, sem acento, sem
    pontuação nas pontas): o léxico sem acento sugere isso, mas a
    normalização **muda a classe**:

    | Texto | Cru (pos, neg) | Normalizado (pos, neg) |
    |---|---|---|
    | `"não gostei"` | (1, 0): **pos** | (1, 1): **neu** (`"não"` vira `nao`) |
    | `"Ótima entrega!"` | (0, 0): **neu** | (1, 0): **pos** |

    O contrato define o token uma vez ("separando por espaço em branco") e
    manda contar "os tokens positivos e negativos". Contar um token e casar
    outro seria ler duas definições numa frase só. Além disso, nenhuma camada
    do projeto padroniza texto (seção "Regras de dados sujos").
  - **Tratar negação** (inverter o token depois de `nao`): o contrato
    define a regra como contagem pura, e tratar a negação mudaria a saída.
  - **Spark:** a tarefa não tem junção nem agregação entre linhas. O estágio
    leva ~0,2 s no container (três medições: 0,21 / 0,22 / 0,20 s); só a
    subida da JVM custaria mais que isso (o `sql` leva ~8 s).
- **Por que a escolha:**
  - **Uma leitura literal, sem divergência silenciosa:** o casamento exato
    erra em `"Ótima!"`, e esse erro fica **visível**. Um aviso de
    diagnóstico conta os tokens que casariam depois da normalização, sem
    mudar a saída. Na amostra, todos os textos estão em minúsculas, sem
    acento e sem pontuação (contei 0 de cada), então as duas leituras dão o
    mesmo resultado nela.
  - **Ordenação:** o `review_id` é texto (`"rev-"` + 12 dígitos com zeros à
    esquerda, 16 caracteres nas 15 linhas). A ordem de texto coincide com a
    numérica nesse formato e é a ordem em que o gerador grava.
  - **Dados sujos:** as regras da seção "Regras de dados sujos". Sem chave
    válida (incluindo o `review_id` numérico), a review é descartada; a
    duplicata mantém a primeira; `text` inválido dá 0 tokens e `neu`, com
    aviso. A linha vazia é ignorada. O arquivo é lido em `utf-8-sig`, para
    um BOM não colar no primeiro token.
  - **Testes (21):**
    - Oráculo em pandas com outro mecanismo (`re.findall(r"\S+")` e
      `isin`) e o léxico **redigitado** do README, sem importar o estágio.
    - Gabarito à mão com 11 casos que seguem o casamento exato:
      `"nao gostei"` dá `neu`, `"não gostei"` dá `pos`, `"Ótima entrega!"`
      dá `neu`, e há casos de tab e espaços duplos.
    - Dados sujos com 18 linhas, arquivo vazio, BOM e diretório sem o
      arquivo.
    - Quatro mutações conferidas, todas detectadas: normalizar antes de
      casar, `split(" ")`, saída sem ordenar e saída sem deduplicar.
- **Limitações e riscos:**
  - **Léxico sem contexto:**
    - Negação: `"pessimo quebrou rapido nao recomendo"` sai `neg` porque
      tem 3 negativos, mas o `recomendo` negado conta como positivo.
    - Intensificadores: `"muito ruim"` dá `neu`, porque `muito` conta como
      positivo.
    - Flexão: `rapido` não casa com `rapida`.
    - Ironia: não é reconhecida.
  - **Texto real com acento ou maiúscula:** com o casamento exato, a
    tendência é ficar `neu`. O aviso de diagnóstico mostra o tamanho do
    problema, mas não o corrige.
  - **`text` inválido infla o `neu`:** na saída, uma review sem texto é
    igual a uma com texto vazio. Só o log distingue os dois casos. As reviews
    não passam pela silver (B11 decidiu deixá-las só no raw, sem consumidor
    na nuvem), então não há quarentena por linha para elas.
  - **Ordem de texto:** `rev-10` fica antes de `rev-9`. Isso vale só para
    ids sem zeros à esquerda, que o gerador não produz.
  - **Memória:** o estágio guarda as reviews em memória para ordenar.
    Medido com 1,25 M de reviews (150 MB): ~12 s e pico de 354 MiB.
- **O que mudaria em outro cenário:**
  - Com texto real, digitado por clientes, criaria uma silver de reviews
    (hoje elas ficam só no raw) e normalizaria nela
    **antes** do estágio, para que contagem e casamento continuassem sobre
    o mesmo token.
  - Com liberdade de método: trataria negação numa janela curta, usaria
    lematização e, com rótulos (o `rating`), passaria a um classificador
    com TF-IDF.
  - Com milhões de reviews: ordenaria com Spark (`sortBy` sobre o
    `review_id`) ou gravaria em partes já ordenadas.

## DW
- **Problema:** ranquear as categorias de `revenue_by_category.csv` (3 na
  amostra, 5 em escala: o gerador tem exatamente 5) e gravar as 5 de maior
  receita, com empate decidido por `category`. A entrada é o CSV do `sql`,
  mas a correção roda o `dw` isolado, então ele valida o arquivo em vez de
  confiar nele.
- **Escolha:** os papéis de um warehouse (`estagios/dw.py`):
  - **Carga, em Python:** valida o CSV (regras da tabela de dados sujos) e
    calcula uma chave inteira em **centavos do valor exibido**:
    `normalizar_preco` → `formatar_2casas` → centavos.
  - **Consulta, em Spark SQL:** a view `receitas` (esquema explícito:
    `category STRING`, `revenue STRING`, `centavos BIGINT`) recebe
    `ROW_NUMBER() OVER (ORDER BY centavos DESC, category ASC)` e o corte
    `rank <= 5`, numa consulta guardada como constante
    (`CONSULTA_TOP_CATEGORIAS`). O texto exibido sai pronto da carga.
  - **Rank sequencial (1, 2, 3):** o trecho do contrato "`rank` começa em 1
    para a maior receita. Empate de receita: `category` crescente" põe o
    desempate na definição do `rank`, o que só faz sentido com ranks
    distintos. Com rank compartilhado (1, 1, 3), "as 5 categorias" poderia
    dar 6 linhas.
- **Alternativas consideradas:**
  - **Comparar o texto do CSV:** `sorted(["9.50", "10.00"])` dá
    `['10.00', '9.50']`, a ordem de grandeza errada; e `"10.3"` e
    `"10.30"` seriam receitas diferentes.
  - **Ordenar pelo float bruto:** `"10.305"` e `"10.30"` não empatariam,
    mas os dois aparecem como `10.30` (`f"{10.305:.2f}"` dá `10.30`). O
    leitor veria duas receitas iguais ordenadas por um valor escondido.
  - **Centavos dentro do SQL** (`ROUND` ou `CAST AS DECIMAL(…,2)`): o
    Spark arredonda half-up (`"10.305"` daria 10.31), e o `f"{x:.2f}"` do
    contrato arredonda o valor binário (10.30). Seriam duas regras para o
    mesmo número: a armadilha do `sql` (B6).
  - **Python puro (`sorted`) ou SQLite:** ~0,2 s em vez de ~7 s. O tema do
    estágio é o warehouse consultado em SQL, e o Spark SQL é o motor dos
    labs (próximo do Hive) e o mesmo do `sql`. O SQLite é um banco
    transacional embutido; ele valida o DDL do modelo dimensional, mas não
    representa o motor analítico.
  - **`RANK()` ou `DENSE_RANK()`:** dão rank compartilhado, contra a leitura
    acima.
  - **Categoria repetida → fica a primeira** (a regra do catálogo): no
    catálogo, a duplicata é o mesmo produto; aqui, duas linhas `moda` são
    somas parciais de uma medida aditiva. Ficar com a primeira descartaria
    receita.
- **Por que a escolha:**
  - Uma única regra do CSV ao `rank`: a mesma função que formata a saída
    decide o empate. O que o leitor vê empatado é tratado como empate.
  - O SQL ordena uma chave inteira exata e não arredonda nada. A ordem de
    texto do Spark (bytes UTF-8) é a do `sorted()` do Python (medido no B6).
  - **Medidas:** amostra ~7,1 s pelo `run.sh` (três medições: 7,25 / 7,16 /
    7,06 s), quase tudo na subida da JVM; escala ~7,5 s (5 linhas de
    entrada).
  - **Testes (10):**
    - Oráculo em pandas sobre a receita da amostra, calculada à parte (sem o
      estágio `sql`), com entrada em arquivo e em diretório.
    - Um caso com `"10.305"`, `"10.30"`, `"10.3"`, `"9.50"` contra
      `"10.00"`, empate entre a 5ª e a 6ª, e corte em 5.
    - Verificação da consulta (`ROW_NUMBER` com `centavos`, sem `ROUND`,
      `CAST`, `RANK`) e do código (o ranking passa por `spark.sql`, sem
      `orderBy`/`limit` de DataFrame).
    - Carga com dados sujos, cabeçalho errado (3 casos), só cabeçalho, BOM e
      avisos.
    - Três mutações conferidas, todas detectadas: ordenar pelo texto,
      ficar com a primeira repetida e cortar em 6. A troca por `RANK()` é
      coberta pela verificação da consulta.
- **Limitações e riscos:**
  - **Leitura do rank:** a frase do contrato admite o rank compartilhado.
    Se a leitura esperada for essa, a saída muda quando houver empate (com
    os dados do gerador, as 5 receitas não empatam).
  - **Empate na 5ª posição:** entra a categoria de nome menor, e a outra
    fica fora sem aviso de "empate no corte". Com 5 categorias no gerador,
    nunca acontece.
  - **Soma das repetidas:** se o arquivo inteiro vier duplicado, a receita
    dobra. O aviso no log é a única defesa.
  - **Custo:** ~7 s de JVM para ordenar 5 linhas. Aceito pelo tema; num
    pipeline de produção, o ranking seria uma view no warehouse.
- **O que mudaria em outro cenário:** com o modelo dimensional carregado
  num warehouse (`docs/modelo-dimensional.md`), o Top-5 seria uma view
  sobre a `fato_compra` × `dim_produto`, com a regra de desempate na view,
  e o estágio só a consultaria.

## visualização
- **Problema:** calcular a participação (`pct_share`) de cada categoria do
  Top-5 e alimentar o painel; e mostrar resultados em ao menos 2 gráficos
  (`docs/visualizacao.md`).
- **Escolha:**
  - **Estágio:** Python puro (`estagios/viz.py`), linha a linha, sobre no
    máximo 5 linhas: `pct_share = revenue / Σ revenue do arquivo × 100`,
    arredondado linha a linha com `formatar_2casas`.
  - **Gráficos:** matplotlib 3.8.4, **fora da imagem da prova**, em
    `scripts/graficos/` (Dockerfile próprio fora da raiz, dependências
    fixadas por `pip freeze`, imagem base por digest, fonte embutida). Em
    dois passos: `coletar.py` na imagem da prova e `graficos.py` na imagem
    dos gráficos.
- **Alternativas consideradas:**
  - **Spark ou pandas no estágio:** uma divisão por linha sobre ≤ 5 linhas
    não ganha nada com um motor; o `viz` leva ~0,2 s pelo `run.sh`.
  - **Forçar a soma em 100** (método do maior resto): mudaria valores que o
    contrato define linha a linha.
  - **Soma ≤ 0:** `nan` quebraria o formato de 2 casas, e falhar (código 1)
    perderia o estágio por um caso de borda. Fica `0.00`, com aviso.
  - **matplotlib no `Dockerfile` da raiz:** o README pede o ambiente com as
    bibliotecas do `requirements.txt`; acrescentar outra mudaria o
    ambiente pedido. Os gráficos são documentação, não saída de estágio.
  - **PNG sem biblioteca** (Python puro com `zlib`, ou Java2D do JDK):
    exigiria escrever um rasterizador e desenhar texto sem fonte.
  - **Gráficos da receita por categoria só em escala, ou do "funil":** as
    respostas estão no gerador (categoria uniforme, pesos 6:3:1); ver
    `docs/visualizacao.md`.
- **Por que a escolha:**
  - **`pct_share` dentro do Top-5:** a fórmula soma "as revenue do arquivo
    de entrada", que é o `top_categories.csv`. Com o gerador (5 categorias),
    é igual à participação no total.
  - **Arredondamento linha a linha:** na amostra, os `pct_share` somam
    **100,01** (48,76 + 37,42 + 13,83), e em escala 100,00. O log registra a
    soma.
  - **Categoria repetida no `viz` fica a de menor `rank`** (e não somada,
    como no `dw`): aqui cada linha é uma posição do ranking, e somar contaria
    a receita duas vezes. O estágio ordena por `rank` antes de deduplicar,
    então o resultado não depende da ordem das linhas no arquivo (na
    primeira versão, ficava a primeira linha do arquivo; corrigido na
    revisão do B8).
  - **Gráficos reproduzíveis:** duas gerações seguidas deram PNG com o
    mesmo sha256. O `dados_graficos.csv` versionado (12 números) permite
    regerar sem os dados em escala.
  - **Testes (9):** oráculo com `Decimal` (outro mecanismo) na amostra;
    entrada em diretório e ordem por `rank`; a soma 99,99 com três receitas
    iguais; soma zero e negativa; negativa com soma positiva; dados sujos
    com BOM; só cabeçalho e cabeçalho errado. Duas mutações conferidas,
    detectadas: saída sem ordenar e só a soma zero tratada.
- **Limitações e riscos:**
  - Com mais de 5 categorias, o `pct_share` deixaria de ser a participação
    no total, e o painel precisaria dizer "do Top-5".
  - A soma dos `pct_share` pode não dar 100.
  - Os gráficos não são regenerados pelo pipeline: se os dados mudarem, é
    preciso rodar os dois passos de novo.
  - A imagem base fixada por digest pode sumir do Docker Hub com o tempo.
- **O que mudaria em outro cenário:** num painel de verdade (Superset sobre
  views no Athena), os gráficos sairiam de consultas a views pré-agregadas
  da gold, e não de PNG gerados uma vez.

## pipeline integrado
- **Problema:** a partir do diretório bruto da amostra, executar os estágios
  anteriores e gravar o `pipeline_summary.json` com exatamente 7 chaves; a
  falha de um estágio não pode gerar um resumo que pareça válido.
- **Escolha:** `estagios/pipeline.py` chama, **no mesmo processo**, o
  `executar` de 7 estágios (pelo `estagios.carregar`, o mesmo caminho da
  CLI), grava as saídas num diretório temporário e **deriva as 7 chaves dos
  arquivos** gravados. Cada estágio Spark abre e encerra a sua sessão, como
  quando roda isolado.
  - **Ordem:** `nosql → nlp → ml → stream → rdd → sql → dw`. Critério:
    falhar cedo e barato. Antes de executar qualquer estágio, o pipeline
    confere se os 6 arquivos de entrada existem, pelos nomes fixos que os
    estágios leem (`ENTRADAS_EXIGIDAS`, com nomes literais; um teste confere
    que batem com o `NOME_ARQUIVO`/`ARQUIVO_*` de cada módulo). Os módulos
    dos estágios só são importados quando cada estágio roda: importados no
    topo, pandas e scikit-learn (~1 s) carregariam antes da conferência e
    fora do relógio de cada estágio. Depois rodam os estágios sem JVM (menos
    de 1 s juntos, quase todo no import do `ml`) e por fim os 4 com Spark,
    em sequência. A única dependência de dados é
    `sql → dw`: o `dw` recebe o arquivo gravado pelo `sql`. A ordem das
    chaves no arquivo não conta: o `escrever_json` ordena as chaves.
  - **Regras de derivação** (leitura com `csv.DictReader`, que não conta o
    cabeçalho e ignora linha vazia; codificação `utf-8-sig`):

    | Chave | Arquivo | Regra |
    |---|---|---|
    | `event_counts` | saída do `stream` | `{event_type: int(count)}`, contagem ≥ 0 |
    | `products_por_categoria` | saída do `nosql` | o objeto JSON, com cada valor conferido: inteiro ≥ 0, `bool` recusado |
    | `usuarios_com_receita` | `revenue_by_user.csv` (`rdd`) | nº de linhas de dados, sem o cabeçalho |
    | `categorias_ranqueadas` | `top_categories.csv` (`dw`) | `category` em ordem de `int(rank)`; os ranks têm de ser exatamente 1..n (sem 0, buraco ou repetição; o `dw` usa `ROW_NUMBER`), senão é erro |
    | `top_category` | idem | a categoria de rank 1, que pela regra acima é a primeira da lista; `null` se a lista for vazia |
    | `ml_accuracy` | saída do `ml` | `float(accuracy)`, o valor do JSON como está (já com 4 casas) |
    | `sentiment_counts` | saída do `nlp` | contagem da coluna `sentiment`, partindo de `{"neg": 0, "neu": 0, "pos": 0}`; rótulo fora dos três é erro |

    Toda saída fora da regra encerra o pipeline com código 1, sem gravar o
    resumo. A validação é a mesma para todas as chaves (antes do ajuste da
    revisão, o `products_por_categoria` passava sem conferir os valores):
    os estágios já têm testes próprios, mas o pipeline é quem garante o
    formato do resumo, e uma saída inesperada não pode virar um resumo que
    parece válido. Um `NaN` em `ml_accuracy` também termina em código 1,
    porque o `escrever_json` usa `allow_nan=False`.

  - **Falha:** o pipeline registra qual estágio quebrou e em quanto tempo,
    e relança a exceção; a CLI devolve `1`. Nenhum arquivo é gravado: o
    resumo só é escrito depois dos 7 estágios, e a escrita é atômica. O
    diretório temporário pertence ao pipeline (`TemporaryDirectory`) e é
    apagado também na falha.
  - **Registro:** log INFO por estágio (início, duração, status) e o tempo
    total; nenhum arquivo além do `--output`. A duração de cada estágio é o
    **tempo total** do estágio, incluindo o import do seu módulo.
- **Alternativas consideradas:**
  - **Subprocesso `run.sh` por estágio:** isolamento total, mas uma JVM por
    estágio Spark (a primeira sessão leva ~6 s no container) e mais 3
    interpretadores Python.
  - **Uma SparkSession compartilhada** (`sessao_spark` reentrante, com
    contador de aninhamento). Medido no container, sobre a amostra: no
    mesmo processo, a 1ª sessão leva 5,95 s (inclui subir a JVM); as
    seguintes, depois de um `stop()`, 0,27–0,29 s, mais ~0,3 s do `stop()`.
    Os 4 estágios Spark levaram 14,3–15,7 s recriando a sessão e
    12,3–12,8 s com uma sessão de fora (2 rodadas cada): ganho de ~2–3 s.
    Não compensa o custo: um contador que precisa sobreviver a exceções, o
    `appName` e as `.config` ignorados na sessão reaproveitada e views
    temporárias que ficariam registradas entre estágios.
  - **Refatorar os estágios para devolver valores** em vez de ler arquivos:
    o resumo poderia divergir da saída isolada, e o enunciado define
    `usuarios_com_receita` pelo arquivo.
  - **Continuar depois de uma falha** e gravar um resumo parcial com `null`:
    viola "exatamente estas chaves" e parece um resultado válido.
  - **Guardar as saídas intermediárias** ao lado do `--output`: o contrato
    é um arquivo; outros arquivos sujariam o diretório de quem chama.
- **Por que a escolha:** reaproveita o código avaliado de cada estágio sem
  alterá-lo; cada estágio roda dentro do pipeline exatamente como roda
  isolado (inclusive a própria sessão Spark, então não há estado vazando
  entre estágios); a falha é rápida quando falta um arquivo.
  - **Medido no container** (`./run.sh pipeline`, amostra, sem rede, 2
    rodadas, duração com o import): 7 estágios em 14,9–15,4 s; `nosql` e
    `nlp` 0,00 s, `ml` 0,78–0,81 s, os 4 com Spark 14,1–14,6 s (`stream`
    6,5–7,1 s, com a subida da JVM). O resumo sai com `top_category =
    livros` e `ml_accuracy = 0.9444`, iguais às saídas isoladas. Com um
    arquivo faltando, código 1 antes de qualquer estágio, em 0,19–0,22 s
    para o processo inteiro; com o `events.parquet`
    corrompido, o log aponta `estágio 'sql' falhou`, código 1, sem arquivo
    e sem sobra do diretório temporário.
  - **Testes:** 32 com estágios falsos (`test_pipeline.py`, ~1,8 s: ordem,
    `dw` lendo o arquivo do `sql`, as 7 chaves e os tipos com `type(...)
    is`, `null` sem categoria, falha no meio, estágio que não grava, cada
    um dos 6 arquivos faltando, saídas inesperadas, incluindo rank fora de
    1..n e contagens inválidas, nomes de entrada iguais aos dos módulos e
    nenhum estágio importado ao carregar o pipeline) e 9 de ponta a ponta
    (`test_pipeline_ponta_a_ponta.py`, ~23 s), que comparam o resumo com
    cada estágio rodado isolado pela CLI, lendo as saídas com pandas, sem
    as funções de derivação do pipeline. Dez mutações conferidas, todas
    detectadas: `rank` ordenado como texto, leitura sem `utf-8-sig`,
    `neu` ausente, sem a conferência prévia, continuar após a falha (as 5
    da 1ª versão) e, no ajuste da revisão, sem checar ranks 1..n, import de
    um estágio no topo, contagem checada com `isinstance` (aceita `bool`),
    `nosql` como está e de novo o `rank` como texto, com o ranking novo.
- **Limitações e riscos:**
  - Sem paralelismo entre estágios independentes (o `nlp` e o `stream`
    poderiam rodar juntos); na amostra, o ganho seria de segundos.
  - Se um estágio mudar o formato da sua saída, a derivação quebra; os
    testes de equivalência pegam isso.
  - O pipeline não executa o `wordcount` nem o `viz` (nenhum gera chave).
- **O que mudaria em outro cenário:** num pipeline de produção, os estágios
  seriam tarefas de um orquestrador (Airflow, Step Functions), com novas
  tentativas e saídas intermediárias persistidas para reprocessar só o que
  falhou.

## api
- **Problema:** servir os resultados agregados por HTTP, em processo próprio,
  atendendo clientes concorrentes, no container sem rede, pronto em até 30 s,
  sem escrever nada, com 404/405 em JSON e respostas com chaves ordenadas.
- **Escolha:** `http.server.ThreadingHTTPServer` da biblioteca padrão
  (`estagios/api.py`), uma thread por conexão.
  - **Carga antes da porta:** os 4 arquivos são lidos e validados antes do
    bind; qualquer falha (arquivo ausente, cabeçalho, `revenue`/`pct_share`
    sem 2 casas, `rank` que não é inteiro ≥ 1, `rank` repetido, categoria
    vazia, JSON que não é objeto ou com `NaN`) termina com código 1, sem
    abrir a porta. É o mesmo "falhar cedo" do pipeline.
  - **Respostas pré-serializadas:** cada resposta é montada uma vez, em
    bytes, na carga. Depois disso nada é escrito em estado compartilhado:
    sem lock.
  - **Texto, não float:** `revenue` e `pct_share` são repassados como estão
    no arquivo (validados por `-?\d+\.\d{2}`); `rank` vira inteiro.
  - **Categoria repetida em `revenue_by_category.csv`: soma**, a regra do
    `dw` (tabela "Regras de dados sujos"). Os dois estágios leem o mesmo
    arquivo, e uma repetição significa a mesma coisa nos dois: somas
    parciais de uma medida aditiva. Com "fica a primeira" (a 1ª versão),
    `/receita-por-categoria/x` mostraria uma receita diferente da que o
    `dw` usou para ranquear `x` (apontado na revisão do B10). A soma é
    exata (`Decimal`) e, como no `dw`, `-0.00` vira `0.00`; um teste
    compara a API com o `dw.carregar` sobre o mesmo arquivo. Diferente do
    `dashboard_dataset.csv`, em que cada linha é uma posição do ranking e
    fica a de menor `rank`, como no `viz`. O
    `/resumo` é relido e serializado de novo pela mesma `serializar_json`
    do `escrever_json` (extraída no `saida.py`): sai com chaves ordenadas
    mesmo se o arquivo não estiver, e com os mesmos bytes quando está.
  - **`top_categories.csv`**, que nenhuma rota serve: formato validado
    (falha) e coerência com o `dashboard_dataset.csv` só como aviso. Cada
    linha do painel precisa existir no top com o mesmo `rank` e `revenue`;
    o contrário não, porque o `viz` descarta categorias repetidas e o painel
    pode ter menos linhas. Exigir igualdade recusaria entradas válidas.
  - **Rotas:** caminhos exatos (`/health/` é 404); query string ignorada
    (o alvo é cortado no `?`: o `urlsplit` leria `//x/y` como host `x`;
    pela rede, o `http.server` já reduz barras iniciais repetidas a uma);
    `{categoria}` é um único segmento, decodificado de percent-encoding em
    UTF-8 estrito depois de separar os segmentos (`%FF` → 400) e comparado
    sem normalizar (`Livros` → 404). O 404 do caminho vem antes do 405.
  - **Métodos:** `GET` e `HEAD`. Qualquer outro método, inclusive inventado
    (um `__getattr__` para `do_*`), recebe 405 com `Allow: GET, HEAD` num
    caminho existente. O `send_error` do `http.server` é substituído, para
    que os erros dele (400, 414, 431) também saiam em JSON. Exceção no
    handler → 500 `{"erro": "erro interno"}`, com traceback no log.
  - **HEAD:** mesmo status e cabeçalhos do GET (inclusive o
    `Content-Length`), sem corpo. A RFC 9110 trata o HEAD como o GET sem o
    corpo, e clientes comuns o usam (`curl -I`, monitores de saúde). Nos
    erros, o HEAD também sai sem corpo, então não leva o `{"erro": ...}`.
  - **Encerramento:** o `serve_forever` roda numa thread própria; a
    principal espera um `threading.Event`; o handler de SIGTERM/SIGINT só
    marca o evento, e a principal chama `shutdown()` e `server_close()`.
    Chamar `shutdown()` dentro do handler travaria, porque o handler roda na
    thread principal e o `shutdown()` espera o laço terminar. O SIGTERM tem
    handler explícito porque o `exec` do `run.sh` faz do Python o PID 1 no
    container, e o PID 1 ignora o SIGTERM sem handler.
  - **Código de saída 0 no SIGTERM e no Ctrl+C:** num serviço, ser
    encerrado é o fim normal, e o encerramento é limpo (porta fechada). Os
    estágios em lote continuam com 130 no Ctrl+C, porque ali a interrupção
    significa trabalho incompleto.
  - **Porta:** o argparse aceita de 0 a 65535 (fora disso, código 2, como
    os outros erros de uso); 0 deixa o sistema escolher e o log informa a
    porta real. Porta em uso: código 1.
  - **Ajustes do servidor:** fila de conexões (`request_queue_size`) de 128,
    em vez dos 5 do `socketserver`; timeout de 10 s por conexão; o
    `server_bind` não chama `socket.getfqdn()`, que consulta o DNS; o
    `handle_error` manda para o logger o que o `socketserver` imprimiria no
    stderr (cliente que desconecta antes da resposta vira um aviso de uma
    linha).
- **Alternativas consideradas:**
  - **Flask, FastAPI ou uvicorn:** fariam o roteamento e os erros, mas o
    ambiente pedido é o do `requirements.txt` (decisão do B2, em
    "Ambiente").
  - **`HTTPServer` sequencial:** uma conexão lenta bloqueia todas; falha no
    requisito de concorrência.
  - **`asyncio`:** concorrência sem threads, mas sem servidor HTTP na
    biblioteca padrão: seria preciso escrever o parser HTTP.
  - **Processos (`ForkingMixIn`):** isolamento que não serve para dados só
    de leitura e com poucas linhas, e cada processo custa mais que uma
    thread.
  - **Subir e responder 500 com arquivo inválido:** esconde o problema
    atrás de um `/health` que responde `ok`.
  - **405 para o HEAD:** mais literal (o contrato lista só GET), mas
    contraria a RFC e quebraria `curl -I`.
  - **Normalizar maiúsculas na categoria:** duas categorias que diferem só
    na caixa colidiriam.
  - **143 no SIGTERM e 130 no Ctrl+C:** segue a convenção 128 + sinal, mas
    trata o fim normal do serviço como erro.
- **Por que a escolha:**
  - **Concorrência:** as threads passam o tempo esperando o socket, e o GIL
    é liberado durante o I/O. Os dados são imutáveis depois da carga.
  - **Medido no container** (sem rede, arquivos gerados da amostra pelos
    estágios `sql → dw → viz` e `pipeline`): do comando ao primeiro
    `/health` 200 em 0,25–0,27 s (3 rodadas), contra o limite de 30 s; a
    carga e a abertura da porta levam menos de 0,01 s. O módulo não importa
    pandas, pyspark nem sklearn (teste). `docker stop`: 418 ms, código 0, e
    o processo 1 do container é o `python3 -m mercadofacil.cli api`. Com a
    mutação que remove o handler de SIGTERM, o mesmo `docker stop` terminou
    com código 137: o SIGTERM foi ignorado e o Docker matou com SIGKILL.
    Os 4 arquivos ficaram com o mesmo sha256 depois do uso.
  - **Fila de conexões:** com a fila padrão (5), 50 requisições paralelas
    levaram 2,3 s, porque o excesso de conexões é recusado e o cliente
    tenta de novo ~1 s depois; com 128, 0,07 s.
  - **Testes:** `test_api.py` (servidor numa thread do pytest, porta 0;
    ~6 s sem os arquivos reais, ~25 s com eles) cobre as 5 rotas,
    percent-encoding (acento, espaço, `/`, `+`, `%FF`), 404 e 405 em JSON,
    HEAD sem bytes de corpo (por socket: o `http.client` descarta o corpo de
    uma resposta a HEAD), requisição malformada, 500, uma conexão pendurada
    que não bloqueia outra, 50 requisições paralelas, diretório intacto
    (sha256 e mtime), log fora do stdout, carga com arquivos ausentes e
    malformados, duplicatas, coerência com o top e os 4 arquivos gerados
    pelos estágios reais. `test_api_processo.py` (~3 s) sobe a API pelo
    `run.sh` em processo próprio: pronta em até 30 s, SIGTERM e SIGINT com
    código 0 e porta fechada, encerramento com conexão pendurada, porta em
    uso e arquivo faltando com código 1 sem abrir a porta.
  - **Mutações conferidas (14), todas detectadas.** Depois da revisão:
    "fica a primeira" em vez da soma, sem a regra do `-0.00`, `urlsplit`
    no lugar do corte no `?` e o laço sem registrar a própria falha (que
    iria para o `threading.excepthook`, direto no stderr; agora vai para o
    logger e vira a causa do erro com código 1). Na 1ª versão (10): `HTTPServer` sequencial
    (no teste da conexão pendurada, com timeout de 10 s no servidor × 2 s
    no cliente, escolhidos juntos), `shutdown()` dentro do handler de sinal
    com o laço na thread principal (trava; o teste de SIGTERM estoura),
    sem handler de SIGTERM, HEAD com corpo, 405 antes do 404, `unquote` com
    `errors="replace"`, sem o `send_error` em JSON, `revenue` passando por
    float, sem o `handle_error` e a fila padrão. Duas sobreviveram à 1ª
    versão dos testes e levaram a testes melhores: o HEAD com corpo (o
    `http.client` não lê o corpo) e o float (`-0.00` e `1234567890123.45`
    voltam iguais do float; só um valor acima de 2⁵³ muda).
- **Limitações e riscos:**
  - Threads sem limite: cada conexão abre uma thread, e muitas conexões
    lentas consomem memória até o timeout de 10 s de cada uma.
  - HTTP/1.0: uma requisição por conexão.
  - Sem autenticação nem TLS (serviço local de consulta).
  - Os dados são lidos uma vez: arquivos novos exigem reiniciar a API.
  - O prazo até o SIGKILL no `docker stop` depende do ambiente: neste
    (Docker 29.5.3, Docker Desktop), o `docker inspect` mostra
    `StopTimeout=1` nos containers criados sem `--stop-timeout` (a imagem
    não define o valor; vem da configuração do daemon), e um `sleep 60`
    como PID 1 também morre em ~1,1 s com 137. Com outro prazo, sem o
    handler a espera seria maior; com o handler, o encerramento leva
    ~0,4 s em qualquer caso.
- **O que mudaria em outro cenário:** em produção, um servidor de aplicação
  (gunicorn com workers, ou uvicorn) atrás de um proxy com TLS e limite de
  conexões, e os dados lidos de views pré-agregadas (Athena ou um banco)
  em vez de arquivos carregados na inicialização.

## Nuvem (AWS)
Uma entrada para cada decisão abaixo, com os mesmos campos:
- Alternativa ao recurso bloqueado para criar o bucket (B12)
- Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- Volume reduzido para a execução local e o primeiro teste na nuvem (B11)
- Regras de validação da silver e tratamento dos rejeitados
- Escolha das tabelas gold
- Tipo e número de workers do job (B13)
- Organização física dos dados comparada no Athena (B12/B13)

As regras completas, com código de motivo, exemplo e teste de cada uma, estão
em `aws-lab/REGRAS_SILVER.md`. Testes em `tests/test_etl.py`.

### Um script, duas trilhas (Spark 3.5.1 local × Glue 4.0)
- **Problema:** o mesmo job precisa rodar no container da prova (Spark 3.5.1,
  sem `awsglue`) e no Glue 4.0 (Spark 3.3), e o teste local não pode passar por
  usar algo que só existe na 3.5.
- **Escolha:** `SparkSession.builder.getOrCreate()` comum (no Glue, devolve a
  sessão que ele criou), parâmetros com `argparse.parse_known_args` (ignora os
  argumentos que o Glue injeta) e script **autocontido**, sem importar o pacote
  `mercadofacil`. A suíte `tests/test_etl.py` roda nas duas versões: na imagem
  da prova e numa imagem de teste com `pyspark==3.3.0`
  (`aws-lab/scripts/imagem_spark33/`, fora da raiz, como a dos gráficos).
- **Alternativas consideradas:** `GlueContext` e `DynamicFrame` (não existem
  no container; exigiriam a imagem oficial do Glue); importar o pacote com
  `--extra-py-files` (mais um artefato a enviar e versionar no S3).
- **Por que a escolha:** não usamos catálogo, bookmarks nem DynamicFrame, os
  três motivos para precisar do `GlueContext`. Medido: 133 testes passam
  no 3.5.1 (B14); no 3.3, 131 passam e 2 são pulados (B12; o job e seus
  testes não mudaram depois) (os de equivalência com o `sql`,
  que é o estágio da imagem da prova).
- **Limitações e riscos:** a imagem 3.3 fixa a versão do Spark, não o ambiente
  do Glue (versão do Java, bibliotecas da AWS, conector do S3); a leitura e a
  escrita em `s3://` só são exercitadas no B13. As regras existem em dois
  lugares (job e `normalizacao.py`): um teste de paridade passa os mesmos
  casos pelos dois, e as diferenças intencionais ficam listadas nele (domínio:
  negativo, mais de 2 casas, fora do long; e `1.0000000000000001`, que o float
  arredonda para inteiro e o job, lendo o texto exato, recusa).
  **Conferido no Glue (B13):**
  - fim normal: as 3 execuções (reduzido, escala e escala com a cópia)
    terminaram `SUCCEEDED`. O script não levanta `SystemExit(0)`, então a
    dúvida sobre como o Glue o trataria não chegou a ser testada;
  - leitura e escrita em `s3://`: o reduzido sujo deu na nuvem o mesmo
    resultado da execução local, em 7 de 7 conferências
    (`comparar_nuvem_local.py`);
  - tempo da etapa 1 (UDF Python): **não isolado**. No container, 11,1 s para
    5 M de linhas com 12 núcleos; no Glue, o job inteiro levou 1.016 s com
    2 workers, que são 1 driver e 1 executor de 4 vCPU (~4.900 eventos por
    segundo). Os grupos de log, que permitiriam somar o tempo da UDF por
    tarefa, foram apagados no encerramento antes dessa conta.
- **O que mudaria:** com bookmarks (carga incremental) ou o catálogo como
  origem, o `GlueContext` passaria a valer a dependência.

### Camadas (`raw`, `silver`, quarentena, `gold`)
- **Problema:** separar o dado como chegou do dado confiável e do dado de
  negócio, sem perder nenhuma linha e permitindo reprocessar.
- **Escolha:** `raw` com tudo o que o gerador produziu, sem alteração; `silver`
  só de `events` (do `.jsonl`) e `products` (do `.parquet`), em Parquet tipado,
  `events` particionada por `ano_mes`; `quarentena` com uma linha por registro
  recusado (texto original, `motivo` e `motivos`), particionada por `base`;
  `gold` com duas tabelas. Etapa 1: raw → silver + quarentena; etapa 2: silver
  **gravada** → gold. Escrita com `overwrite` (rodar de novo dá o mesmo
  resultado: testado, inclusive a lista de arquivos).
- **Alternativas consideradas:** ler o `products.json`; partição de `events`
  por dia ou por `event_type`; `reviews` e `features` também na silver.
- **Por que a escolha:**
  - O `products.json` é um array indentado: o Spark só o lê com `multiLine`,
    como uma unidade (250.000 produtos em escala, um erro perde todos). O
    Parquet já vem tipado e paraleliza.
  - `ano_mes`: 5 M de eventos a 1 por minuto cobrem cerca de 9,5 anos, ~115
    partições; por dia seriam ~3.470 partições de arquivos pequenos; por
    `event_type`, 3 partições desbalanceadas. Medido no volume de 100.000:
    3 partições, 598,7 KiB por arquivo em média. Em escala, no Glue (B13):
    115 partições, 99,0 MB, ~0,86 MB por arquivo.
  - `reviews` e `features` não têm consumidor na nuvem: tratar sem uso seria
    custo sem decisão. Ficam no raw, de onde podem ser reprocessadas.
- **Limitações e riscos:** a quarentena guarda o texto original, que pode ter
  dado pessoal (`user_id`): o acesso a ela deve ser tão restrito quanto o do
  raw. Arquivos de ~0,6 MiB por partição são pequenos para o Athena.
- **O que mudaria:** com carga diária, a partição seria pela data de chegada,
  e a escrita passaria a sobrescrever só as partições recebidas
  (`partitionOverwriteMode=dynamic`).

### Volume reduzido para a execução local e o primeiro teste na nuvem
- **Problema:** o contrato pede o job executado localmente "sobre volume
  menor", com resultado coerente, e a primeira execução no Glue deve custar
  pouco e mostrar a quarentena funcionando. O gerador só produz dados limpos.
- **Escolha:** **gerar** o volume com o próprio gerador
  (`gerar_dados.py --modo escala --seed 42 --volume 100000`) e injetar
  sujeira conhecida com `aws-lab/scripts/sujar_dados.py` (seed 42, taxa 1%),
  que grava um manifesto com a quarentena esperada por motivo. Tudo em
  `aws-lab/data/reduzido/`, fora do git; o `executar_job_local.sh` refaz os
  passos.
- **Alternativas consideradas:** recortar as primeiras N linhas dos 5 M da
  escala; usar a amostra de 60 eventos; usar só a base suja dos testes
  (`tests/dados/etl_sujo/`).
- **Por que a escolha:**
  - O gerador deriva o catálogo do volume (`_num_produtos`: volume ÷ 20).
    Recortar 100 mil eventos dos 5 M deixaria eventos que citam os 250.000
    produtos da escala: ou o catálogo vai inteiro (35 MB de JSON, maior que o
    volume que se quer reduzir) ou parte das compras fica sem produto. Gerado
    com `--volume 100000`, vêm 5.000 produtos coerentes com os eventos.
  - A amostra é pequena demais para medir: 60 eventos não dizem nada sobre
    tempo, partições ou tamanho de arquivo.
  - A base suja dos testes prova cada regra isoladamente, mas não mostra o
    job num volume em que as contas importam. Com o manifesto, a execução
    local confere cada motivo contra o esperado: na execução local e no Glue,
    **1.026 de 100.176** linhas de eventos e **15 de 5.005** produtos foram
    para a quarentena, iguais ao manifesto (B11 e B13).
- **Limitações e riscos:** a sujeira é inventada, com taxa e motivos
  escolhidos por nós: prova que as regras funcionam, não qual seria a taxa de
  erro real. O volume de 100 mil cobre só 3 meses de `ts` (3 partições).
- **O que mudaria:** com dados reais, o volume menor seria uma amostra
  estratificada por mês dos dados de produção, e a sujeira, a que aparecesse.

### Regras de validação da silver e tratamento dos rejeitados
- **Problema:** o contrato pede tipos, nulos, duplicata por `event_id`,
  `event_type` fora do domínio e preço inválido, com quarentena e motivo; e o
  gerador produz dados limpos por construção (ids únicos, `event_type` do
  domínio, preço positivo com 2 casas), então nada provaria as regras.
- **Escolha:**
  - **Leitura:** texto + `json.loads` do Python numa UDF, com os números
    guardados como texto exato. Medido nas duas versões: o `from_json` com
    esquema `STRING` devolve `12.50` como `12.5`, `1e2` como `100.0` e
    `1704067200.0` como `1.7040672E9`, o que quebraria as regras de casas e de
    inteiro. Custo medido em 5 M de linhas no container (12 núcleos): UDF
    11,1 s × `from_json` 10,5 s.
  - **Regras:** 17 códigos para `events` e 7 para `products`, com prioridade
    fixa (`REGRAS_SILVER.md`). Preço ≥ 0 (o 0 é válido) e no máximo 2 casas no
    valor; `ts` entre 0 e o fim do ano 9999 (um `ts` gigante derrubaria a
    conversão para `ano_mes` dentro da UDF); `event_type` sem padronizar caixa.
  - **Duplicatas de eventos:** depois da validação. Mesmo conteúdo normalizado
    (retransmissão): fica uma, as outras com `EVENT_ID_DUPLICADO`. Conteúdo
    diferente (conflito): **todas** com `EVENT_ID_CONFLITANTE`.
  - **Duplicatas de produtos:** fica a primeira do arquivo, a regra e o
    mecanismo do `sql` (`ROW_NUMBER` sobre a posição), antes da validação.
  - **Esquema de produtos errado** (ex.: `product_id` em texto): o job falha
    antes de gravar; é mudança de esquema, não linha suja.
  - **Invariante** `registros no raw = silver + quarentena`, conferido antes de
    gravar (raw contado da fonte) e depois (silver e quarentena relidas); o job
    falha se não fechar. Contagens em `_metricas`.
  - **Base suja:** `tests/dados/etl_sujo/events.jsonl` (versionada, escrita à
    mão, cada motivo ao menos uma vez) e `aws-lab/scripts/sujar_dados.py`
    (seed, ~1% das linhas, com manifesto da quarentena esperada).
- **Alternativas consideradas:** `from_json`/`PERMISSIVE` (perde a diferença
  entre nulo e inválido e normaliza números); preço inválido virando nulo,
  como no `sql`; no conflito, ficar com a menor `ts`; validar a invariante só
  no teste.
- **Por que a escolha:**
  - O contrato lista "preços inválidos" entre as validações da silver, com
    quarentena; "mesma regra do `sql`" vale para o **cálculo** da gold. Com
    entrada limpa, gold e `sql` são iguais (testado, inclusive com produto
    repetido de outra categoria no início do arquivo); com entrada suja, a
    diferença são exatamente as compras na quarentena, com motivo.
  - No conflito, escolher um preço seria uma decisão de negócio sem base.
  - Um job com status `SUCCEEDED` e contagem errada é pior que um job que
    falha. Medido: removendo a quarentena dos inválidos do `union`
    (mutação), o job termina com `invariante violado em events (antes de
    gravar): 30 registros no raw ≠ 7 silver + 4 quarentena`.
  - Mutações: 7 erros plantados no job (invariante, conflito como duplicata,
    produto que fica é o último, preço negativo aceito, `event_type`
    padronizado, `append` no lugar de `overwrite`, gold sem filtro de compra);
    os 7 são detectados pelos testes.
  - Execução local (100.000 eventos, 1% de sujeira): a quarentena por motivo é
    igual à sujeira injetada nos 14 tipos, e o invariante fecha sobre os
    arquivos gravados (`REGRAS_SILVER.md`, "Execução local").
- **Limitações e riscos:** a UDF Python tira as linhas da JVM (no Glue, com
  menos núcleos por worker, o custo é medido no B13). "Primeira linha do
  arquivo" para produtos só vale com um arquivo. Um produto em quarentena tira
  as compras dele da gold (17 na execução local), mesmo quando o problema é só
  no preço de catálogo, que a receita não usa.
- **O que mudaria:** com volume muito maior, um parser na JVM que preserve o
  texto (ex.: `get_json_object`, a medir) no lugar da UDF; com um dono do dado
  para decidir conflitos, a regra de desempate (ex.: o mais recente por data
  de chegada).

### Tabelas gold
- **Problema:** ao menos duas tabelas de negócio, uma delas a receita por
  categoria com a regra do `sql`.
- **Escolha:** `receita_por_categoria` (`category`, `revenue` decimal(22, 2),
  `compras`) e `receita_mensal_por_categoria` (`ano_mes`, `category`,
  `revenue`, `compras`, `ticket_medio`). Soma em decimal, exata, no tipo
  que o `SUM` dá, `decimal(22, 2)`, sem estreitar (um cast estreito
  viraria `null` em silêncio num estouro, com o ANSI desligado: medido).
- **Alternativas consideradas:** funil por categoria (`purchase / view`).
- **Por que a escolha:** o gerador sorteia o `event_type` de forma
  independente em cada evento, com pesos fixos (`docs/analise.md` §2.4): não
  há jornada view → carrinho → compra, e uma taxa de conversão por categoria
  mediria os pesos do gerador mais o acaso. A receita mensal é descritiva e
  não supõe uma jornada. A série sai praticamente plana por construção (1
  evento por minuto, categoria uniforme); a tabela existe pela estrutura
  (painel, consultas por mês no Athena, comparação de partição do B12).
- **Limitações e riscos:** `ticket_medio` é arredondado (`ROUND`, meia para
  cima) e não soma de volta à receita.
- **O que mudaria:** com dados reais de sessão (um `session_id`), o funil
  passaria a ter leitura e seria a segunda tabela.

### Bucket sem `aws_s3_bucket` (alternativa ao recurso bloqueado)
- **Problema:** o enunciado pede um bucket privado, criado pelo Terraform e
  esvaziado e removido no `destroy`, mas uma SCP do Learner Lab bloqueia o
  recurso `aws_s3_bucket`; e o provider tem de ficar em `aws` 5.31.0.
- **Escolha:** `aws_cloudformation_stack` com um template `AWS::S3::Bucket`
  montado em HCL (`jsonencode`), com Block Public Access, SSE-S3 e
  `BucketOwnerEnforced`, **cada um desligável por variável**; um
  `terraform_data` esvaziador (`aws s3 rm --recursive` no destroy) que o
  Terraform destrói antes do bucket; reserva `bucket_via = "cli"` em dois
  `terraform_data`: um cria e apaga o bucket (recriado só se o **nome**
  mudar) e outro aplica as garantias (reaplicado quando a lista muda, sem
  destroy). Reserva `script_via = "cli"` para o upload do script. Bucket sem
  versionamento. Uma sonda (`sonda_lab.sh`) testa cada chamada antes do
  apply, inclusive `HeadObject` e `GetObjectTagging`, que o `aws_s3_object`
  faz a cada refresh (conferido no código do provider 5.31.0).
- **Alternativas consideradas:** o `aws_s3_bucket` (bloqueado); o provider
  `awscc` (Cloud Control API: outro provider, fora do "aws fixado em
  5.31.0"); só o CLI por `local-exec` (o state não conhece o bucket, e o
  destroy depende de um script); criar o bucket à mão (não é recriável por
  comando documentado).
- **Por que a escolha:** a SCP bloqueia ações de API, e o CloudFormation
  executa as ações de bucket com as credenciais do operador: se a SCP mirar o
  recurso do Terraform (e não o `s3:CreateBucket`), a stack passa; se mirar a
  ação, a reserva também falharia, e a sonda mostra isso em 1 minuto. A
  stack fica no state (o `plan` mostra drift, o `destroy` a remove). Cada
  propriedade do bucket é uma chamada própria (`PutPublicAccessBlock` etc.);
  uma negada faria a stack inteira voltar atrás, por isso cada uma pode ser
  desligada, ficando no padrão da AWS para ela. Sem versionamento, o
  esvaziador apaga tudo de uma vez (com versões, sobrariam versões antigas e
  marcadores). Conferido sem AWS: `fmt`, `validate`, plan de fumaça nas duas
  trilhas (8 e 7 recursos), template gerado com e sem cada propriedade, e as
  validações do nome do bucket (13 nomes inválidos recusados, cada um pela
  regra certa). Na revisão do B12, a reserva tinha criação e garantias num
  recurso só: desligar uma garantia no meio da sessão substituía o recurso e
  o `rb --force` apagava o bucket com o raw e as camadas. Reproduzido com um
  `aws` falso no PATH (o 2º apply chamou `rb --force` e `create-bucket`);
  depois da separação, o mesmo cenário só reaplica as duas garantias
  restantes.
- **Resultado no Lab (B13):** a stack foi criada em ~20 s nas duas sessões,
  com as três garantias, e removida pelo destroy. A sonda achou a causa do
  bloqueio do `aws_s3_bucket`: a SCP nega `s3:GetObjectLockConfiguration`, uma
  das 15 leituras que o recurso faz logo depois de criar o bucket, e o
  provider 5.31.0 não tolera esse erro. A reserva por CLI não precisou ser
  usada.
- **Limitações e riscos:** o esvaziador roda o AWS CLI no host do
  `destroy`. A política "só TLS" no bucket ficou de fora (mais uma chamada,
  `PutBucketPolicy`, que a SCP pode negar). A regra de nome é mais estrita
  que a do S3 (sem ponto).
- **O que mudaria:** numa conta sem a SCP, o `aws_s3_bucket` com
  `force_destroy = true`, versionamento e a política de TLS.

### Tipo e número de workers do job
- **Problema:** escolher o tipo e o número de workers do Glue Job para as
  medições do Lab e para a estimativa de 1 TB.
- **Escolha:** `G.1X × 2` como padrão (variáveis `glue_worker_type` e
  `glue_workers`); o `executar_glue.sh` aceita `GLUE_WORKERS=<n>` para mudar
  o número só numa execução.
- **Alternativas consideradas:** G.2X (o dobro de memória e de DPU por
  worker); mais workers desde o início.
- **Por que a escolha:** 2 é o mínimo de um job Spark, e a escala (~1 GB)
  coube sem erro de memória em G.1X, então G.2X só dobraria o custo. Medido
  (B13): com 2 workers, 1.016 s e 0,5644 DPU-h; com 6 workers, 300 s e
  0,50 DPU-h, mesmo gravando a cópia sem partição.
- **Limitações e riscos:** no B12 escrevi que mais workers "só trocam tempo
  por paralelismo, não DPU-horas". A medição mostrou outra coisa: com 2
  workers, um deles é o driver (o log contínuo tinha só os streams `driver`
  e `-1`), e metade das DPUs não processa dados. A estimativa de 1 TB usa as
  execuções de 2 workers e por isso tende a superestimar o custo.
- **O que mudaria:** para 1 TB, primeiro a carga incremental: reprocessar
  1 TB por dia (1.713 a 2.570 DPU-h) levaria 171 a 257 h com 10 workers e não
  cabe no timeout de 30 min com nenhum número razoável de workers. Com 1/30
  do volume por dia, 60 a 90 workers G.1X levam de ~40 min a ~1,5 h, com o
  timeout ajustado para ~2 h; conferindo o spill antes de pensar em G.2X e as cotas do Glue
  da conta (`aws-lab/nuvem.md`, seção 2.4, "Janela do lote").

### Organização física comparada no Athena
- **Problema:** comparar duas organizações da mesma tabela pelo volume
  escaneado e pelo tempo do Athena, explicando a diferença.
- **Escolha:** a silver de eventos particionada por `ano_mes` × uma cópia sem
  partição, **as duas gravadas pelo job** (`--copia-sem-particao`, passado só
  na execução da comparação, não nos argumentos padrão): mesmo
  motor, Parquet snappy, mesmo número de arquivos (`repartition(k)`, k = nº
  de arquivos da particionada), `ano_mes` como coluna comum. Duas consultas
  (um mês × todo o período), 5 execuções cada, com o reaproveitamento de
  resultados desligado; reporta bytes (determinísticos) e mediana, mínimo e
  máximo do tempo do motor (`athena.py comparar`).
- **Alternativas consideradas:** CTAS do Athena a partir da silver; partição
  por `event_type`; comparar Parquet × JSON.
- **Por que a escolha:** o CTAS muda mais de um fator: compressão padrão
  GZIP (o Spark usa snappy), número e tamanho dos arquivos e row groups, e
  cria no máximo 100 partições (a escala tem ~115 meses). Gravando as duas
  pelo Spark, a única diferença é a partição; os testes provam o mesmo nº de
  arquivos, a mesma compressão, os mesmos registros e nenhuma pasta de
  partição, e três mutações (com partição, um arquivo, GZIP) são detectadas.
  Parquet × JSON compararia formato, não organização.
- **Limitações e riscos:** com ~1 GB de entrada, o tempo é dominado pela
  partida da consulta e varia entre execuções (daí a mediana); a diferença
  relevante está nos bytes. A cópia custa mais uma escrita no job; por isso
  ela não é padrão (com 1 TB por dia, regravaria a silver inteira todo dia
  para uma comparação feita uma vez), e o custo da seção 2.4 usa a execução
  sem ela.
- **Resultado (B13, mês `2028-06`):** com filtro de um mês, a particionada
  escaneou 194 KB contra 26,7 MB (137 vezes menos), pela poda de partição; sem
  filtro, os bytes foram iguais (1,28 MB) e a mediana da particionada foi
  maior (1.150 contra 730 ms), mas as faixas se sobrepõem: é uma tendência,
  não uma conclusão, com 5 execuções. Tabela completa em `aws-lab/nuvem.md`, seção 3.
- **O que mudaria:** com consultas que filtram por outra coluna (ex.:
  `user_id`), a comparação seria partição × ordenação (`sortWithinPartitions`)
  para aproveitar as estatísticas min/max dos row groups.

### Terraform: versões e lock file
- **Problema:** a infra tem de ser recriável por outra pessoa com o mesmo
  provider (`aws` 5.31.0, exigido) e um Terraform compatível.
- **Escolha:** `required_version = ">= 1.4.0, < 2.0.0"` (o `terraform_data`
  existe desde a 1.4; as validações usam `regex`, não `startswith`, que só
  existe na 1.5); provider `= 5.31.0`; o `.terraform.lock.hcl` **versionado**,
  com hashes para linux/darwin (amd64 e arm64) e windows_amd64
  (`terraform providers lock`). Terraform roda no host (1.16.0).
- **Alternativas consideradas:** ignorar o lock file (o que o `.gitignore`
  fazia desde o B1); rodar o Terraform numa imagem Docker fixada.
- **Por que a escolha:** ignorar o lock foi um **erro do B1**, corrigido
  aqui: sem ele, o `init` de outra pessoa aceita qualquer binário que case
  com a versão, sem conferir o hash. A HashiCorp recomenda versioná-lo; ele só
  tem hashes, nenhum segredo. A imagem Docker do Terraform precisaria das
  credenciais e do AWS CLI dentro do container (o esvaziador usa o CLI).
- **Limitações e riscos:** o `init` precisa de rede (baixa o provider); o
  `plan` real precisa de credenciais e só roda no Lab. No B12 o plan rodou
  com credenciais falsas, fora do repositório, só para conferir o grafo; no
  B13, o plan real deu 8 recursos sem erros (`aws-lab/evidencias/saidas/`).
  O primeiro apply da sessão 1 falhou só nos crawlers, criados antes do
  bucket: faltava um `depends_on`, corrigido e testado.
- **O que mudaria:** num time, um backend remoto para o state (S3 + trava),
  em vez do state local.
