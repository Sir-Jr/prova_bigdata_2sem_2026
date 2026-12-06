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
- **Problema:**
- **Escolha:**
- **Alternativas consideradas:**
- **Por que a escolha:**
- **Limitações e riscos:**
- **O que mudaria em outro cenário:**

## stream
(mesmos campos)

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
