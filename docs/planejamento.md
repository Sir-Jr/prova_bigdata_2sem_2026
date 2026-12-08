# Planejamento do projeto — Plataforma de dados da MercadoFacil

> Documento escrito **antes** da implementação, conforme o enunciado. As
> revisões feitas ao fim do projeto ficam registradas na seção
> "Revisão pós-implementação", sem apagar o plano original.

## 1. Problema de negócio

A MercadoFacil é um marketplace de e-commerce que registra cada interação dos
clientes (visualização, inclusão no carrinho e compra), mantém um catálogo de
produtos e recebe avaliações em texto. Hoje esses dados estão dispersos em
arquivos de formatos diferentes (JSON Lines, JSON, Parquet e texto livre), sem
um fluxo único que os transforme em informação para decisão.

A empresa precisa responder, de forma confiável e reproduzível:

- **Quanto cada categoria e cada cliente gera de receita?**
- **Como os clientes se distribuem no funil** `view → add_to_cart → purchase`?
- **O que os clientes dizem dos produtos** (sentimento das avaliações)?
- **É possível prever a conversão** de um evento a partir de atributos simples?

Tudo isso precisa funcionar tanto na amostra local quanto no volume de produção
(milhões de eventos), o que exige ferramentas distribuídas e uma infraestrutura
em nuvem recriável.

## 2. Objetivos (mensuráveis)

| # | Objetivo | Métrica de sucesso |
|---|---|---|
| O1 | Entregar os 11 estágios executáveis por uma interface única (`./run.sh`) | 11 de 11 estágios terminam com código 0 no container, sem rede |
| O2 | Resultados corretos e reproduzíveis | Saídas idênticas em duas execuções seguidas; testes próprios passando (100%) |
| O3 | Usar a tecnologia de cada tema | Cada estágio usa o paradigma/API pedido, justificado em `docs/DECISOES.md` |
| O4 | Pipeline em camadas na nuvem | Job Glue em `SUCCEEDED` sobre o dataset em escala; contagem de entrada = silver + quarentena |
| O5 | Infraestrutura como código | `terraform fmt -check`, `validate` e `plan` sem erros; `destroy` remove tudo |
| O6 | Consumo dos resultados | API responde `/health` em até 30 s; ≥ 2 gráficos com pergunta de negócio |
| O7 | Custo controlado | Estimativa de custo para 1 TB por base documentada; `terraform destroy` ao fim de cada sessão |

## 3. Dados e fontes

Todos os dados vêm do gerador determinístico `gerar_dados.py` (seed 42), que é
a **fonte única** tanto da amostra local quanto do dataset em escala. O mesmo
schema vale para os dois volumes.

| Arquivo | Formato | Campos | Amostra | Escala (padrão) |
|---|---|---|---:|---:|
| `events.jsonl` / `events.parquet` | JSON Lines / Parquet | `event_id`, `user_id`, `product_id`, `event_type`, `price`, `ts` | 60 | 5.000.000 |
| `products.json` / `products.parquet` | array JSON / Parquet | `product_id`, `category`, `brand`, `price`, `title` | 10 | 250.000 |
| `reviews.jsonl` | JSON Lines | `review_id`, `product_id`, `rating`, `text` | 15 | 1.250.000 |
| `titles.txt` | texto, 1 título por linha | texto livre | 10 | 250.000 |
| `features.parquet` | Parquet | `event_id`, `price`, `price_ratio`, `event_type_idx`, `user_bucket`, `converteu` | 60 | 5.000.000 |

Além da amostra e da escala completa, um **volume reduzido** é gerado com
`--volume` pequeno para o job local e para a primeira execução na AWS.

Contagens da amostra medidas nos arquivos de `data/amostra/`. As contagens em
escala foram derivadas das regras do gerador (produtos = eventos ÷ 20; reviews =
eventos ÷ 4) e serão **confirmadas na geração** do dataset em escala.

Características relevantes, observadas no gerador e na amostra:

- **Domínios fechados:** 3 tipos de evento (proporção aproximada de 6 : 3 : 1),
  5 categorias, 5 marcas e 50 usuários (`user_id` de 1000 a 1049).
- **Dados pessoais:** `user_id` identifica um cliente (pseudônimo) e o texto das
  avaliações pode conter informação pessoal. Os cuidados ficam em
  `docs/fundamentos.md`.
- **Licença e acesso:** dados sintéticos fornecidos pela disciplina, sem
  restrição de uso para o projeto.

## 4. Ferramentas de Big Data (e por que cada uma)

| Camada / tema | Ferramenta | Por que |
|---|---|---|
| Ambiente | Docker (Python 3.10 + JDK 17 + bibliotecas de `requirements.txt`) | Mesmo ambiente para desenvolvimento e correção; a correção roda sem rede |
| Lote distribuído (MapReduce) | Implementação explícita de map → shuffle → reduce | O tema exige o paradigma visível no código |
| Fluxo | Spark Structured Streaming (fonte de arquivos) | Consome eventos como fluxo sem depender de um broker externo, que não existe no container sem rede |
| NoSQL | Modelo de **documentos** materializado **dentro do processo**: uma coleção de documentos em memória, sem servidor, com a contagem expressa como agregação no estilo `$group`. Em produção, o alvo seria um MongoDB | O catálogo é semiestruturado e lido por categoria, e o documento casa com o JSON de origem. Um servidor de banco não existe no container sem rede (risco de Ingestão, seção 6); a implementação exata é decidida no bloco do estágio `nosql` |
| Processamento | Spark RDD (baixo nível) e Spark SQL/DataFrame (alto nível) | Cada estágio exige uma API diferente do Spark |
| Machine Learning | scikit-learn (`DecisionTreeClassifier`) | Configuração imposta pelo enunciado, para resultado reproduzível |
| NLP | Léxico de sentimento | Regra imposta pelo enunciado; simples e explicável |
| Data Warehouse | Modelo dimensional (esquema estrela) e ranking Top-N | Organiza as métricas de negócio em fato e dimensões |
| Visualização | Gráficos PNG gerados por código a partir dos dados agregados | Reproduzível; usa a saída já agregada, não a base bruta |
| API | Servidor HTTP com atendimento concorrente | Expõe os resultados para consumo, sem escrever nada |
| Nuvem | S3, Glue Job (Glue 4.0), Glue Crawler, Glue Data Catalog e Athena | Serviços gerenciados e serverless disponíveis no AWS Academy Learner Lab |
| Infraestrutura | Terraform (provider `aws` 5.31.0) | Infraestrutura reproduzível, versionada e removível |

A escolha detalhada de cada estágio (alternativas, motivos e limitações) fica
em `docs/DECISOES.md`.

## 5. Arquitetura

[![Desenho de arquitetura](img/arquitetura.png)](img/arquitetura.png)

*Clique na imagem para abrir em resolução completa.* Arquivo-fonte editável:
[`img/arquitetura.dot`](img/arquitetura.dot) (Graphviz). Para regenerar a imagem:

```bash
dot -Tpng docs/img/arquitetura.dot -o docs/img/arquitetura.png
```

**Legenda.** Setas: contínua = fluxo de dados (lê/grava); tracejada =
execução ou controle (chama, executa, assume a role); pontilhada =
provisionamento pelo Terraform. Bordas: grossa = existe ou já implementado;
fina = previsto. A cada bloco concluído, o componente correspondente passou a
ter borda grossa, e o desenho registrou a evolução do projeto. Na versão final
(B14), todos os componentes estão implementados; só as pastas de dados gerados
(não versionados) mantêm a borda fina, com entrada própria na legenda.

### Decisões de desenho

1. **Quatro blocos, mostrando onde cada componente roda.** (1) a máquina local
   (WSL), com a origem dos dados e as ferramentas de controle; (2) a AWS;
   (3) o container Docker; (4) o consumo, dividido em local (4a) e nuvem (4b).
   O fluxo segue de cima para baixo, da origem ao usuário. Os números só
   identificam os blocos (as trilhas 2 e 3 são paralelas, não sequenciais) e
   seguem a ordem de leitura do desenho: de cima para baixo, da esquerda para
   a direita.
2. **Fronteira de credenciais.** A máquina local é o único lugar com as
   credenciais temporárias do Learner Lab. O container roda sem rede e sem
   credenciais AWS e não envia nada para a nuvem. Tudo o que chega à AWS passa
   pelo Terraform ou pelo AWS CLI. Isso reduz o risco de vazar segredos e
   reproduz o ambiente da correção.
3. **A amostra é referência fixa.** `data/amostra/` é usada como está, só para
   leitura, porque a correção usa exatamente esses bytes. O gerador só é
   executado por nós para produzir os dados da trilha de nuvem, que não são
   versionados: o **volume reduzido** (`--volume` pequeno, em
   `aws-lab/data/reduzido/`), usado no job local e na primeira execução na AWS,
   e o **volume completo** (5 M eventos, em `aws-lab/data/escala/`). O volume
   reduzido é **gerado**, e não recortado dos 5 M (ver `DECISOES.md`).
4. **Interface única (`run.sh`).** Qualquer estágio entra pelo mesmo comando
   (uma seta só, até o grupo de estágios). Cada caixa de estágio mostra o
   contrato `← entrada → saída`; o `sql` lê um diretório.
5. **Linhagem real entre os estágios.** `sql → dw → viz` passam arquivos de um
   para o outro. O `pipeline` executa **sete** estágios (stream, nosql, rdd,
   sql, dw, ml e nlp) e monta o `pipeline_summary.json` com 7 chaves. Os dois
   números coincidem, mas não há correspondência um a um: o `sql` não gera
   chave, mas alimenta o `dw`, que gera duas (`categorias_ranqueadas` e
   `top_category`). O `wordcount` é avaliado isoladamente e o `viz` alimenta a
   API e os gráficos; nenhum dos dois entra no resumo.
6. **Entradas da API explícitas.** A API lê exatamente os 4 arquivos do
   contrato: `revenue_by_category.csv`, `top_categories.csv`,
   `dashboard_dataset.csv` e `pipeline_summary.json`.
7. **Estágios agrupados por tecnologia** (Spark, Python sem Spark e
   scikit-learn), o que deixa explícito quais estágios dependem da JVM.
8. **Um só script de ETL, duas trilhas.** O script de `aws-lab/job/` roda
   localmente sobre o volume reduzido (gravando silver, quarentena e gold em
   disco) e, na nuvem, é enviado ao prefixo `scripts/` do bucket, de onde o
   Glue Job o lê pelo parâmetro `script_location`. Assim a lógica avaliada
   localmente é a mesma que roda na AWS.
9. **Medalhão completo.** `raw` guarda os arquivos sem alteração, para permitir
   o reprocessamento. `silver` guarda Parquet tipado e validado. `quarentena`
   guarda as linhas rejeitadas com o motivo, para que nada se perca em
   silêncio. O Glue Job é **um script com duas etapas**: a etapa 1 lê o `raw`
   e grava `silver` e `quarentena`; a etapa 2 lê a `silver` e grava a `gold`.
   A gold, portanto, é derivada da silver, nunca do raw.
10. **Metadados separados dos dados.** O crawler infere o esquema da gold e o
    registra no Glue Data Catalog. O Athena usa o catálogo para ler os arquivos
    da gold no S3 e grava os resultados das consultas em `athena-results/`, no
    mesmo bucket. Esse prefixo também precisa ser esvaziado no `destroy`.
11. **IAM sem criação de roles.** O Glue Job e o crawler assumem a `LabRole`
    existente, referenciada por ARN, porque o Learner Lab não permite criar
    roles nem policies.
12. **Terraform fora do caminho do dado.** Ele cria e destrói o bucket (por uma
    alternativa ao `aws_s3_bucket`, bloqueado no Lab e justificada em
    `aws-lab/nuvem.md`), o banco do catálogo, o Glue Job, o crawler e o upload
    do script. O envio do dataset (`aws s3 cp`) e o disparo do job ficam com o
    AWS CLI.
13. **Consumo e registro.** A API e os gráficos leem saídas já agregadas e não
    escrevem nada (4a). As consultas no Athena geram as evidências e a
    comparação de organização física do `nuvem.md` (4b). O usuário final
    (o professor) consome a API, os gráficos e os registros da nuvem.

## 6. Riscos

| Fase | Risco | Prob. | Impacto | Mitigação |
|---|---|:---:|:---:|---|
| Ambiente | Imagem Docker não construir ou divergir do pedido (Python 3.10, JDK 17, versões fixas) | Média | Alto | Construir e testar a imagem logo no início; versões fixadas pelo `requirements.txt` |
| Ambiente | Python local (3.14) incompatível com PySpark 3.5.1 | Alta | Médio | Todos os testes rodam dentro do container |
| Ingestão | Ferramentas que dependem de rede ou serviço externo (broker, banco) indisponíveis na correção | Alta | Alto | Usar alternativas embutidas, documentadas em `DECISOES.md` |
| Ingestão | Mudança de esquema entre amostra e escala | Baixa | Médio | Esquema explícito na leitura; mesmo gerador para os dois volumes |
| Tratamento | Nulos, duplicatas, tipos e valores fora do domínio no dataset em escala | Média | Médio | Regras da silver documentadas e quarentena com motivo; conferência de contagens |
| Tratamento | O gerador produz dados limpos (tipos fixos, preços positivos, `event_id` únicos): as regras da silver nunca seriam acionadas e a quarentena ficaria vazia | Certa | Médio | Base de teste "suja" criada por nós (nulos, duplicatas, `event_type` inválido, preço inválido) para provar cada regra no job local |
| Tratamento | Erros de arredondamento ou ordenação na saída | Média | Alto | Formatação centralizada (2 casas) e testes próprios por estágio |
| Análise | Spark gravar diretórios `part-*` em vez de um arquivo | Alta | Alto | Utilitário que consolida a saída em um único arquivo |
| Análise | Vazamento de dados no ML (`event_type_idx` determina o rótulo) | Alta | Médio | Usar apenas as features pedidas e explicar em `analise.md` |
| Nuvem | Recurso `aws_s3_bucket` bloqueado por SCP | Certa | Alto | Alternativa justificada em `aws-lab/nuvem.md` |
| Nuvem | Sessão do Learner Lab expira (cerca de 4 h); credenciais temporárias | Alta | Médio | Rodar primeiro com volume pequeno; roteiro de comandos pronto antes da sessão |
| Nuvem | Custo de recursos esquecidos ligados | Média | Médio | `terraform destroy` ao fim de cada sessão |
| Segurança | Credenciais ou estado do Terraform versionados | Baixa | Alto | `.gitignore` com tfstate, tfvars, `.env` e credenciais |
| Visualização | Lentidão ao plotar dados brutos | Baixa | Baixo | Gráficos só sobre dados agregados |

## 7. Cronograma

Os blocos seguem a ordem de dependência. Cada bloco termina com testes e um
commit próprio, para que o histórico mostre a evolução do projeto.

| Bloco | Entrega | Depende de | Data prevista |
|---|---|---|---|
| B1 | Planejamento, desenho de arquitetura e início do registro de IA | – | 2026-12-05 |
| B2 | Ambiente: `Dockerfile`, `run.sh`, CLI e utilitários de saída | B1 | 2026-12-06 |
| B3 | Estágio `wordcount` (MapReduce) | B2 | 2026-12-06 |
| B4 | Estágio `stream` (Structured Streaming) | B2 | 2026-12-06 |
| B5 | Estágio `nosql` (modelo de documentos e round-trip) | B2 | 2026-12-06 |
| B6 | Estágios `rdd` e `sql` | B2 | 2026-12-07 |
| B7 | Estágios `ml` e `nlp` | B2 | 2026-12-07 |
| B8 | Estágios `dw` e `viz`, com os gráficos | B6 | 2026-12-07 |
| B9 | Estágio `pipeline` | B3–B8 | 2026-12-07 |
| B10 | Estágio `api` e `docs/api.md` | B9 | 2026-12-08 |
| B11 | Job ETL local (silver, quarentena, gold) e `REGRAS_SILVER.md` | B2 | 2026-12-08 |
| B12 | Terraform e `aws-lab/nuvem.md` (sem AWS) | B11 | 2026-12-08 |
| B13 | Execução no Learner Lab e evidências | B12 | 2026-12-08 |
| B14 | Documentação final e revisão deste planejamento | todos | 2026-12-09 |

> **Prazo final da entrega: 2026-12-09.** São 5 dias (05 a 09/12). A execução
> na AWS (B13) foi posta em 08/12 para deixar o dia 09 como margem: se a
> sessão do Learner Lab falhar ou expirar, ainda há uma janela para repetir.
> O dia 09 fica reservado para a documentação final, a revisão do desenho e a
> entrega (PR com `entrega/<RA>.md`).

## 8. Revisão pós-implementação

Escrita no B14 (2026-12-08). As seções 1 a 7 ficam como foram planejadas, com
as correções feitas ao longo do caminho; aqui está o que mudou e por quê. O
detalhe de cada mudança está em `DECISOES.md` e em `aws-lab/nuvem.md`.

### 8.1 Ferramentas

| Planejado | O que foi feito | Por quê |
|---|---|---|
| Bucket por "uma alternativa ao `aws_s3_bucket`" (sem escolha) | **Stack do CloudFormation** criada pelo Terraform (`aws_cloudformation_stack`), mais um esvaziador (`terraform_data`) que apaga os objetos no `destroy`; reserva pela AWS CLI | No Lab, a sonda mostrou que a SCP nega `s3:GetObjectLockConfiguration`, uma das leituras que o recurso `aws_s3_bucket` do provider 5.31.0 faz depois de criar. A stack não faz essa leitura e passou na SCP |
| Spark do container para testar o job | Também uma **segunda imagem com Spark 3.3**, só para os testes do job | O Glue 4.0 roda Spark 3.3: o mesmo script foi testado nas duas versões, e as diferenças (o `from_json` normaliza números) mudaram a forma de ler o raw |
| "Servidor HTTP com atendimento concorrente" | **Biblioteca padrão** (`ThreadingHTTPServer`) | O `requirements.txt` não tem framework web, e o ambiente pedido é o das versões dele |
| Gráficos gerados por código | matplotlib numa **imagem própria**, fora da imagem da prova | Não acrescentar bibliotecas ao ambiente pedido |
| Produtos lidos do `products.json` | No ETL, o `products.parquet` | O JSON é um array indentado: o Spark teria de ler os 250.000 produtos como uma unidade só |
| Um crawler | **Dois crawlers** (gold; silver + cópia sem partição) e um **workgroup** do Athena com limite de bytes | A comparação de organização física (B12) precisava catalogar a silver nas duas versões |
| Comparação no Athena por CTAS | A cópia sem partição gravada **pelo próprio job** (`--copia-sem-particao`) | O CTAS mudaria também a compressão e não aceita mais de 100 partições (são ~115 meses) |

### 8.2 Desenho de arquitetura

- O nó do Glue Job ganhou as duas etapas lado a lado (o cluster tinha um
  espaço vazio), e a seta do Terraform passou a apontar para o bucket e para
  os recursos do Glue, e não para a borda do bloco da AWS.
- Entraram a quarentena, o prefixo `analise/` (cópia sem partição), o segundo
  crawler, o workgroup e, no rótulo do Terraform, a stack e o esvaziador.
- Todos os componentes da AWS passaram a "implementado" depois da execução no
  Learner Lab (B13).
- O desenho do B1 contava "seis" estágios no pipeline; eram sete (o `sql` e o
  `dw` contavam como um). Corrigido no B2.

### 8.3 Cronograma

| Bloco | Previsto | Realizado | Observação |
|---|---|---|---|
| B1–B8 | 05 a 07/12 | 05 a 07/12 | no prazo |
| B9, B10 | 07 e 08/12 | 07/12 | adiantados |
| B11, B12 | 08/12 | 07/12 | adiantados |
| B13 | 08/12 | 07/12 (20:30–20:55) e 08/12 (00:05–02:20) | duas sessões do Lab: a primeira foi encerrada antes do envio do volume completo, que levou 36,6 min pela banda de upload |
| B14 | 09/12 | 08/12 | o dia 09 ficou como margem, como planejado |

O que o planejamento não previu:

- **O upload foi o gargalo da nuvem**, e não o processamento: com o
  paralelismo padrão da AWS CLI, o envio de ~939 MiB falhou por
  `RequestTimeout`. O `enviar_raw.sh` passou a aceitar um paralelismo menor.
- **Credenciais de sessão encerrada:** o `sts get-caller-identity` responde
  mesmo com elas. A validação passou a exigir uma chamada que depende de
  permissão.
- **Revisões externas:** cada bloco passou por perguntas de preparação e por
  uma revisão depois dos commits, o que gerou commits de ajuste em quase
  todos os blocos (registrados em `USO_DE_IA.md`).

### 8.4 Onde o histórico mostra a evolução

Cada bloco gerou seus próprios commits no repositório, na ordem do cronograma:
o planejamento e o desenho primeiro (B1), depois o ambiente (B2), um estágio
ou par de estágios por bloco (B3 a B10), a nuvem (B11 a B13) e a revisão final
(B14). Os commits de ajuste de cada revisão ficam logo depois do bloco que
corrigem. O desenho foi atualizado nos mesmos commits dos blocos que
implementaram cada componente, e é possível acompanhar a evolução dele com
`git log --oneline -- docs/img/arquitetura.dot`.
