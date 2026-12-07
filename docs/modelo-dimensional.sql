-- Modelo dimensional da MercadoFacil: constelação de fatos com dimensões
-- conformadas. Justificativa do grão, das chaves e das medidas em
-- docs/modelo-dimensional.md.
--
-- Dialeto: SQL ANSI, num subconjunto portável (CREATE TABLE, PRIMARY KEY,
-- FOREIGN KEY, UNIQUE, CHECK, DECIMAL). O teste tests/test_modelo_dimensional.py
-- executa este arquivo no SQLite (biblioteca padrão do Python), carrega a
-- amostra e roda a consulta do fim. Limite do teste: o SQLite aplica PK, FK e
-- CHECK, mas não os tipos (DECIMAL vira REAL por afinidade de tipo).

-- ===================================================================== dimensões

-- Tempo, no grão de dia. Chave inteligente AAAAMMDD (convenção de DW).
-- Atenção: o ts do gerador é sintético (1 evento a cada 60 s a partir de
-- 2024-01-01); análises por dia, mês ou hora refletem o gerador.
CREATE TABLE dim_tempo (
    sk_tempo     INTEGER     NOT NULL PRIMARY KEY,   -- AAAAMMDD
    data         DATE        NOT NULL UNIQUE,
    ano          SMALLINT    NOT NULL,
    mes          SMALLINT    NOT NULL CHECK (mes BETWEEN 1 AND 12),
    dia          SMALLINT    NOT NULL CHECK (dia BETWEEN 1 AND 31),
    dia_semana   SMALLINT    NOT NULL CHECK (dia_semana BETWEEN 1 AND 7)  -- 1 = segunda
);

-- Produto, com chave substituta e estrutura de SCD tipo 2: uma linha por
-- versão do produto. A chave natural (product_id) fica como atributo.
-- Vigência em INSTANTE (TIMESTAMP), no intervalo SEMIABERTO
-- [valido_de, valido_ate): um evento pertence à versão se
-- valido_de <= ts < valido_ate. A versão antiga fecha com valido_ate igual ao
-- valido_de da nova (o mesmo instante), então cada instante cai em exatamente
-- uma versão. Com DATE e intervalo fechado, um evento do dia da mudança
-- casaria com as duas versões e contaria em dobro.
CREATE TABLE dim_produto (
    sk_produto      INTEGER        NOT NULL PRIMARY KEY,
    product_id      INTEGER        NOT NULL,             -- chave natural
    category        VARCHAR(50)    NOT NULL,
    brand           VARCHAR(50)    NOT NULL,
    title           VARCHAR(200),
    preco_catalogo  DECIMAL(12, 2) NOT NULL,
    valido_de       TIMESTAMP      NOT NULL,             -- início, incluído
    valido_ate      TIMESTAMP      NOT NULL,             -- fim, excluído; 9999-12-31 00:00:00 na atual
    atual           SMALLINT       NOT NULL CHECK (atual IN (0, 1)),
    UNIQUE (product_id, valido_de),
    CHECK (valido_de < valido_ate)                       -- intervalo semiaberto não vazio
);

-- Usuário: a fonte só tem o id. Fica como dimensão para receber atributos
-- (cidade, segmento) sem mudar as fatos.
CREATE TABLE dim_usuario (
    sk_usuario  INTEGER NOT NULL PRIMARY KEY,
    user_id     INTEGER NOT NULL UNIQUE                  -- chave natural
);

-- Tipo de evento (3 linhas). A ordem é só de apresentação: no gerador, os
-- tipos são sorteados de forma independente, sem sequência entre eles.
CREATE TABLE dim_tipo_evento (
    sk_tipo_evento  SMALLINT    NOT NULL PRIMARY KEY,
    event_type      VARCHAR(20) NOT NULL UNIQUE,
    ordem           SMALLINT    NOT NULL UNIQUE
);

-- ========================================================================= fatos

-- Navegação. Grão: uma linha por evento (view, add_to_cart ou purchase).
-- event_id é dimensão degenerada. Medidas: quantidade (aditiva) e
-- preco_evento (não aditiva: só média, mínimo e máximo).
CREATE TABLE fato_evento (
    event_id        VARCHAR(20)    NOT NULL PRIMARY KEY,
    sk_tempo        INTEGER        NOT NULL REFERENCES dim_tempo (sk_tempo),
    sk_produto      INTEGER        NOT NULL REFERENCES dim_produto (sk_produto),
    sk_usuario      INTEGER        NOT NULL REFERENCES dim_usuario (sk_usuario),
    sk_tipo_evento  SMALLINT       NOT NULL REFERENCES dim_tipo_evento (sk_tipo_evento),
    ts              TIMESTAMP      NOT NULL,
    preco_evento    DECIMAL(12, 2),
    quantidade      SMALLINT       NOT NULL DEFAULT 1 CHECK (quantidade = 1)
);

-- Venda. Grão: uma linha por compra (os eventos purchase). Medida:
-- valor_compra (aditiva). Separada da navegação para que um AVG não misture
-- os 90% de eventos que não são compra. Preço nulo fica NULL (não soma).
CREATE TABLE fato_compra (
    event_id      VARCHAR(20)    NOT NULL PRIMARY KEY,   -- degenerada
    sk_tempo      INTEGER        NOT NULL REFERENCES dim_tempo (sk_tempo),
    sk_produto    INTEGER        NOT NULL REFERENCES dim_produto (sk_produto),
    sk_usuario    INTEGER        NOT NULL REFERENCES dim_usuario (sk_usuario),
    valor_compra  DECIMAL(12, 2)
);

-- Avaliação. Grão: uma linha por review. A fonte não tem usuário nem data da
-- review, então só há a dimensão produto. Medida: rating (não aditiva: média).
CREATE TABLE fato_avaliacao (
    review_id   VARCHAR(20) NOT NULL PRIMARY KEY,        -- degenerada
    sk_produto  INTEGER     NOT NULL REFERENCES dim_produto (sk_produto),
    rating      SMALLINT    NOT NULL CHECK (rating BETWEEN 1 AND 5)
);

-- ============================================================= CONSULTA ANALÍTICA
-- Pergunta: qual categoria converte mais visualizações em compras, quanto
-- cada uma fatura e qual o valor médio de uma compra?
-- Conversão = compras / visualizações no mesmo recorte (razão entre
-- contagens, não passagem entre etapas: a fonte não liga uma compra a uma
-- visualização anterior). Drill-across: contagens da fato_evento e receita da
-- fato_compra, unidas pela dimensão conformada dim_produto.
-- Não sai do revenue_by_category.csv: ele só tem a receita das compras.
WITH navegacao AS (
    SELECT p.category,
           SUM(CASE WHEN t.event_type = 'view'        THEN f.quantidade ELSE 0 END) AS visualizacoes,
           SUM(CASE WHEN t.event_type = 'add_to_cart' THEN f.quantidade ELSE 0 END) AS carrinhos,
           SUM(CASE WHEN t.event_type = 'purchase'    THEN f.quantidade ELSE 0 END) AS compras
    FROM fato_evento AS f
    JOIN dim_produto     AS p ON p.sk_produto = f.sk_produto
    JOIN dim_tipo_evento AS t ON t.sk_tipo_evento = f.sk_tipo_evento
    GROUP BY p.category
),
vendas AS (
    SELECT p.category,
           SUM(c.valor_compra) AS receita,
           AVG(c.valor_compra) AS ticket_medio
    FROM fato_compra AS c
    JOIN dim_produto AS p ON p.sk_produto = c.sk_produto
    GROUP BY p.category
)
SELECT n.category,
       n.visualizacoes,
       n.carrinhos,
       n.compras,
       ROUND(100.0 * n.compras / NULLIF(n.visualizacoes, 0), 2) AS conversao_pct,
       ROUND(COALESCE(v.receita, 0), 2)                         AS receita,
       ROUND(v.ticket_medio, 2)                                 AS ticket_medio
FROM navegacao AS n
LEFT JOIN vendas AS v ON v.category = n.category
ORDER BY conversao_pct DESC, n.category;
