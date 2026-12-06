# Fundamentos de Big Data — MercadoFacil

> Estado: a seção **HDFS** está completa (bloco B3). As seções 1 a 3 serão
> escritas no bloco B14, com números medidos nos dados.

## 1. Características de Big Data na MercadoFacil

*A preencher no B14: características (volume, velocidade, variedade,
veracidade, valor) sustentadas por números reais da amostra e do dataset em
escala.*

## 2. Estratégia de escalabilidade

*A preencher no B14: estratégia adotada, justificativa e trade-offs.*

## 3. Riscos éticos e de privacidade

*A preencher no B14: dados que exigem cuidado, norma aplicável (LGPD) e
medidas adotadas.*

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
