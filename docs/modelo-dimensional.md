# Modelo dimensional da MercadoFacil

Este documento propõe o modelo dimensional (Data Warehouse) da MercadoFacil:
o grão, as tabelas, as chaves e as medidas. O DDL e a consulta analítica
estão em [`modelo-dimensional.sql`](modelo-dimensional.sql). O teste
`tests/test_modelo_dimensional.py` executa esse arquivo, carrega a amostra e
confere a consulta (seção 7).

## 1. Processos de negócio e grão

A fonte tem três processos, e cada um vira uma tabela fato com o seu grão.
Todas compartilham as mesmas dimensões (**dimensões conformadas**), num
esquema de **constelação de fatos**.

| Fato | Processo | Grão: uma linha por… | Fonte |
|---|---|---|---|
| `fato_evento` | navegação | **evento** (`view`, `add_to_cart` ou `purchase`) de um usuário sobre um produto num instante | `events` |
| `fato_compra` | venda | **compra** (os eventos `purchase`) | `events` (`event_type = purchase`) |
| `fato_avaliacao` | avaliação | **review** de um produto | `reviews` |

**Por que o grão evento:** é o mais fino da fonte, e o resto se agrega a
partir dele. A conversão (compras / visualizações) só existe nesse grão: o
`revenue_by_category.csv` do estágio `sql` só traz a receita das compras.

**O que o grão permite responder:**
- receita, compras e conversão por categoria, marca, produto, usuário e dia;
- o valor médio de uma compra (ticket médio);
- receita × nota média por categoria (drill-across entre `fato_compra` e
  `fato_avaliacao` pela `dim_produto`).

**O que ele impede**, por falta de dado na fonte:
- análise de sessão ou de jornada: não há `session_id`, e uma compra não é
  ligada a uma visualização anterior. Na amostra, nenhuma das 6 compras tem
  um `view` anterior do mesmo usuário e produto;
- quantidade de itens por compra (não há `quantity`);
- avaliação por usuário ou por data (`reviews` não tem `user_id` nem `ts`).

## 2. Esquema

```text
fato_evento    ──► dim_tempo, dim_produto, dim_usuario, dim_tipo_evento
fato_compra    ──► dim_tempo, dim_produto, dim_usuario
fato_avaliacao ──► dim_produto

dim_produto é conformada entre as três fatos (drill-across);
dim_tempo e dim_usuario entre fato_evento e fato_compra.
```

| Tabela | Chave primária | Chave natural | Atributos |
|---|---|---|---|
| `dim_tempo` | `sk_tempo` (`AAAAMMDD`) | `data` | ano, mês, dia, dia da semana |
| `dim_produto` | `sk_produto` (substituta) | `product_id` + `valido_de` | categoria, marca, título, preço de catálogo, `valido_de`, `valido_ate`, `atual` |
| `dim_usuario` | `sk_usuario` (substituta) | `user_id` | (só o id na fonte) |
| `dim_tipo_evento` | `sk_tipo_evento` | `event_type` | ordem de apresentação |
| `fato_evento` | `event_id` (degenerada) | — | FKs para as 4 dimensões; `ts`, `preco_evento`, `quantidade` |
| `fato_compra` | `event_id` (degenerada) | — | FKs para tempo, produto e usuário; `valor_compra` |
| `fato_avaliacao` | `review_id` (degenerada) | — | FK para produto; `rating` |

O `event_id` e o `review_id` ficam na fato como **dimensões degeneradas**:
identificam a linha, mas não têm atributos que justifiquem uma tabela.

## 3. Chaves: substitutas e SCD tipo 2

As dimensões usam **chave substituta** (um inteiro gerado na carga), e a
chave natural da fonte fica como atributo. O motivo principal é a
`dim_produto`: se um produto mudar de categoria, a receita antiga precisa
continuar na categoria em que foi vendida.

| Estratégia | Efeito quando um produto muda de `moda` para `casa` |
|---|---|
| SCD tipo 1 (sobrescreve) | Toda a receita histórica do produto passa para `casa`, inclusive a vendida quando ele era `moda` |
| **SCD tipo 2** (nova versão) | Entra uma linha nova (nova `sk_produto`, `valido_de` = instante da mudança, `atual = 1`); a antiga é fechada (`valido_ate` = o mesmo instante, `atual = 0`). Os eventos antigos continuam apontando para a versão `moda` |

Com a chave natural (`product_id`) como PK, o tipo 2 é impossível: não
cabem duas versões do mesmo produto.

**Como a carga funcionaria:**
- **Vigência em instante e intervalo semiaberto:** `valido_de` e
  `valido_ate` são `TIMESTAMP`, e a versão vale em `[valido_de, valido_ate)`:
  o início entra e o fim não. A versão antiga fecha com `valido_ate` igual ao
  `valido_de` da nova, então cada instante pertence a exatamente uma versão.
  O `CHECK (valido_de < valido_ate)` recusa um intervalo vazio.
- **Primeira carga:** uma versão por produto, com `valido_de` = instante do
  primeiro evento da fonte, `valido_ate = 9999-12-31 00:00:00` e
  `atual = 1`.
- **Cargas seguintes:**
  1. Compara o retrato novo de `products` com as linhas `atual = 1`, pela
     chave natural, nos atributos rastreados (`category`, `brand`).
  2. Quando há diferença, fecha a versão antiga (`valido_ate` = instante
     da carga, `atual = 0`) e insere a nova (`valido_de` = o mesmo
     instante).
  3. A fato encontra a versão certa pela chave natural, com
     `valido_de <= ts AND ts < valido_ate`.

**Por que não `DATE` com intervalo fechado** (a primeira versão deste
modelo): se o produto muda às 14:30, a versão antiga fecha em `2024-03-10`
e a nova abre em `2024-03-10`. Um evento desse dia casa com as duas versões
e conta em dobro, receita inclusive. O teste
`test_scd2_mudanca_no_meio_do_dia_nao_conta_em_dobro` mostra os dois casos:
na regra atual, eventos às 09:00, às 14:30 e às 16:00 do dia da mudança caem
em uma versão cada (`moda`, `casa`, `casa`); na regra antiga, em duas.

**Limite:** a estrutura está pronta, e a regra de vigência é testada com
uma mudança simulada, mas **a fonte atual não exercita o SCD**. O
`products` é um retrato único, sem histórico, e o gerador nunca muda a
categoria de um produto. Todas as versões carregadas são a primeira.

## 4. Medidas

| Medida | Tabela | Tipo | Como usar |
|---|---|---|---|
| `quantidade` (= 1) | `fato_evento` | **Aditiva** | `SUM` por qualquer dimensão: contagem de eventos |
| `preco_evento` | `fato_evento` | **Não aditiva** | Só `AVG`, `MIN` e `MAX`. Somar o preço visto em `view` não tem significado |
| `valor_compra` | `fato_compra` | **Aditiva** | `SUM` é a receita, por qualquer dimensão |
| `rating` | `fato_avaliacao` | **Não aditiva** | `AVG`; a soma de notas não significa nada |
| `price_ratio` | — | **Não aditiva** (razão) | Fica **fora** da fato. Deriva-se de `preco_evento / preco_catalogo` quando preciso. A média de razões não é a razão das somas |
| taxa de conversão | — | **Não aditiva** (razão) | **Não é armazenada.** Calcula-se na consulta: soma das compras / soma das visualizações (soma antes, divide depois) |

**Semiaditiva** (soma em algumas dimensões, mas não no tempo, como estoque
ou saldo): **não existe nestes dados**. Nenhuma medida da fonte é um
retrato de posição.

**Por que duas fatos, e não uma com `valor_compra = 0`:** numa só fato de
eventos, 90% das linhas teriam `valor_compra = 0`, e um `AVG(valor_compra)`
distraído daria o ticket médio dividido por 10. O teste
`test_ticket_medio_sem_zeros_da_navegacao` mostra isso na amostra: a média
sobre todos os eventos é exatamente 6/60 da média sobre as compras.

## 5. Tempo sintético

O `ts` do gerador começa em 2024-01-01 e avança **60 s por evento**
(`TS_STEP` em `gerar_dados.py`). A amostra cobre 60 minutos, e os 5 M de
eventos em escala cobrem 5.000.000 × 60 s ≈ **9,51 anos**, um evento por
minuto, sem sazonalidade, sem pico e sem fim de semana. A `dim_tempo` está
no modelo porque um DW real precisa dela, mas **qualquer análise por dia,
mês ou hora sobre estes dados mostra o gerador**, e não o negócio.

## 6. DDL: dialeto e diferenças para o Athena

O DDL está em SQL ANSI, num subconjunto portável: `CREATE TABLE`, `PRIMARY
KEY`, `FOREIGN KEY ... REFERENCES`, `UNIQUE`, `CHECK`, e `DECIMAL(12, 2)`
para dinheiro. Foi executado no SQLite (seção 7); não o testei em outro
banco. No Athena
(Hive/Trino sobre S3), que é o destino da camada gold na nuvem, mudaria:
- tabelas `CREATE EXTERNAL TABLE ... STORED AS PARQUET LOCATION 's3://...'`;
- PK, FK, UNIQUE e CHECK não existem: as chaves são só documentais, e a
  integridade fica a cargo da carga (o job ETL);
- a `fato_evento` seria particionada por data (`PARTITIONED BY (dt)`), para
  que um filtro de período leia menos dados e custe menos.

## 7. Consulta analítica e validação

**Pergunta:** qual categoria converte mais visualizações em compras, quanto
cada uma fatura e qual o valor médio de uma compra?

A consulta (fim do `.sql`) faz um **drill-across**: as contagens vêm da
`fato_evento` e a receita vem da `fato_compra`, unidas pela dimensão
conformada `dim_produto`. A conversão é a **razão entre contagens** no mesmo
recorte. Não é a passagem de um cliente de uma etapa para a outra, que a
fonte não registra.

**Resultado na amostra** (saída do SQLite no teste):

| category | visualizações | carrinhos | compras | conversão (%) | receita (R$) | ticket médio (R$) |
|---|---|---|---|---|---|---|
| moda | 8 | 3 | 2 | 25.00 | 251.16 | 125.58 |
| eletronicos | 16 | 4 | 2 | 12.50 | 679.58 | 339.79 |
| livros | 16 | 7 | 2 | 12.50 | 885.52 | 442.76 |

**As mesmas medidas em escala** (5 M eventos, calculadas com pandas sobre
`aws-lab/data/escala/`):

| category | visualizações | compras | conversão (%) | ticket médio (R$) |
|---|---|---|---|---|
| casa | 602.670 | 100.951 | 16.75 | 255.24 |
| eletronicos | 602.853 | 100.496 | 16.67 | 256.19 |
| esporte | 594.729 | 99.098 | 16.66 | 253.05 |
| moda | 603.468 | 100.446 | 16.64 | 255.60 |
| livros | 598.291 | 99.347 | 16.61 | 254.82 |

**Leitura honesta:**
- Na amostra, `moda` parece converter o dobro (25% contra 12,5%). São 2
  compras em 8 visualizações: uma compra a mais ou a menos muda tudo.
- Em escala, todas as categorias convertem **16,6% a 16,8%**, e a média
  geral é 16,67% = 1/6. É exatamente a razão dos pesos do gerador
  (`EVENT_TYPE_WEIGHTS = (6, 3, 1)`: 1 compra para cada 6 visualizações). O
  resultado mostra o gerador, e não o comportamento dos clientes, pelo
  mesmo motivo "por construção" do `docs/analise.md` §4.
- A pergunta continua boa para dado real, e o modelo continua necessário
  para respondê-la: exige o grão evento e a `dim_tipo_evento`.

**O que o teste prova** (`tests/test_modelo_dimensional.py`, 8 testes):
1. o DDL executa e cria as 7 tabelas;
2. PK, UNIQUE (chave natural e versão do SCD), FK (`PRAGMA foreign_keys =
   ON`) e CHECK recusam dados inválidos;
3. a carga da amostra fecha as contagens (60 eventos, 6 compras, 15
   reviews), e a receita da `fato_compra` é igual à do estágio `sql`
   (1816,26);
4. a consulta dá o mesmo resultado que um cálculo independente em pandas;
5. o ticket médio sem a `fato_compra` sai dividido por 10.
6. a vigência do SCD 2 em `[valido_de, valido_ate)` põe cada evento do dia
   de uma mudança simulada em uma única versão, e o `CHECK` recusa um
   intervalo vazio. O teste também mostra que a regra antiga (`DATE`,
   intervalo fechado) contaria esses eventos em dobro.

**O que ele não prova:** os tipos. O SQLite usa **afinidade de tipo**:
`DECIMAL(12, 2)` vira `REAL` (ponto flutuante), e uma coluna `INTEGER`
aceita texto. O modo `STRICT` (SQLite ≥ 3.37) recusaria texto, mas não aceita
`DECIMAL`, e mudar o DDL para ele quebraria a portabilidade. Por isso o
teste `test_sqlite_nao_prova_os_tipos` deixa a limitação explícita, e o
dinheiro é comparado em centavos. Num banco com `DECIMAL` exato, a soma
seria exata.

**Como reproduzir:**

```bash
docker run --rm --network none mercadofacil python -m pytest -q tests/test_modelo_dimensional.py
```

As medidas em escala (precisam de `events.parquet` e `products.parquet` em
`aws-lab/data/escala/`; o comando de geração está em `docs/visualizacao.md`):

```bash
docker run --rm --network none -v "$PWD/aws-lab/data/escala:/escala:ro" mercadofacil python -c '
import pandas as pd
e = pd.read_parquet("/escala/events.parquet", columns=["product_id", "event_type", "price"])
p = pd.read_parquet("/escala/products.parquet", columns=["product_id", "category"])
m = e.merge(p, on="product_id")
c = pd.crosstab(m.category, m.event_type)
c["conversao_pct"] = (100 * c["purchase"] / c["view"]).round(2)
c["ticket_medio"] = m[m.event_type == "purchase"].groupby("category").price.mean().round(2)
print(c.sort_values("conversao_pct", ascending=False))'
```
