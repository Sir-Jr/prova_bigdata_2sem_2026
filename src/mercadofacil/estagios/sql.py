"""Estágio ``sql``: receita por categoria com a API estruturada e SQL.

Contrato (README, "Spark SQL e DataFrames"):

- entrada: **diretório** com ``events.parquet`` e ``products.parquet``;
- saída: ``revenue_by_category.csv`` (``category,revenue``), que o ``dw`` lê;
- ``revenue`` = soma de ``events.price`` dos ``purchase``, juntando eventos e
  produtos por ``product_id`` e agrupando por ``products.category``; 2 casas;
  ordem por ``category`` crescente;
- a agregação é expressa em **SQL**.

A API de DataFrame aparece só para ler os parquet e registrar as views; o
join, o filtro, a agregação e a ordenação ficam na consulta SQL abaixo.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

from mercadofacil.saida import escrever_csv, formatar_2casas
from mercadofacil.spark import sessao_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

ARQUIVO_EVENTOS = "events.parquet"
ARQUIVO_PRODUTOS = "products.parquet"
CABECALHO = ("category", "revenue")
COLUNAS_EXIGIDAS = {
    "events": ("product_id", "event_type", "price"),
    "products": ("product_id", "category"),
}

log = logging.getLogger("mercadofacil.sql")

# Catálogo com um produto por product_id. Uma duplicata no catálogo duplicaria
# a receita no join; fica a primeira linha do arquivo (_ordem), como no nosql.
_PRODUTOS_UNICOS = """
produtos_unicos AS (
    SELECT product_id, category
    FROM (
        SELECT product_id, category,
               ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY _ordem) AS n
        FROM products
    )
    WHERE n = 1
)"""

# A consulta do contrato. Regras de dados sujos (as mesmas do stream/nosql/rdd):
# - categoria nula ou vazia fica fora (como no nosql);
# - price inválido vira NULL de forma explícita (TRY_CAST), igual com o ANSI
#   ligado (padrão do Spark 4) ou desligado (padrão do 3.5); sem ele, um price
#   em texto dependeria de cast implícito e daria erro com o ANSI ligado;
# - price nulo não soma; categoria só com compras sem preço aparece com a
#   receita conhecida, 0 (COALESCE), como o usuário no rdd;
# - sem ROUND: o arredondamento é feito uma vez, em formatar_2casas, porque o
#   ROUND do Spark é half-up e o f"{x:.2f}" do contrato é half-even;
# - ORDER BY de texto no Spark compara bytes UTF-8 = ordem de code point,
#   a mesma do sorted() do Python.
CONSULTA_RECEITA_POR_CATEGORIA = f"""
WITH {_PRODUTOS_UNICOS}
SELECT p.category AS category,
       COALESCE(SUM(TRY_CAST(e.price AS DOUBLE)), 0) AS revenue
FROM events AS e
JOIN produtos_unicos AS p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
  AND p.category IS NOT NULL AND p.category <> ''
GROUP BY p.category
ORDER BY p.category
"""

# Diagnóstico de dados sujos (só para o log), também em SQL.
CONSULTA_DIAGNOSTICO = f"""
WITH {_PRODUTOS_UNICOS},
compras AS (SELECT * FROM events WHERE event_type = 'purchase'),
por_categoria AS (
    SELECT p.category, SUM(TRY_CAST(c.price AS DOUBLE)) AS receita
    FROM compras AS c JOIN produtos_unicos AS p ON c.product_id = p.product_id
    WHERE p.category IS NOT NULL AND p.category <> ''
    GROUP BY p.category
)
SELECT
    (SELECT COUNT(product_id) - COUNT(DISTINCT product_id) FROM products)
        AS produtos_duplicados,
    (SELECT COUNT(*) - COUNT(product_id) FROM products)
        AS produtos_sem_id,
    (SELECT COUNT(*) FROM compras AS c
        LEFT JOIN produtos_unicos AS p ON c.product_id = p.product_id
        WHERE p.product_id IS NULL)
        AS compras_sem_produto,
    (SELECT COUNT(*) FROM compras AS c
        JOIN produtos_unicos AS p ON c.product_id = p.product_id
        WHERE p.category IS NULL OR p.category = '')
        AS compras_sem_categoria,
    (SELECT COUNT(*) FROM compras WHERE price IS NULL)
        AS compras_sem_preco,
    (SELECT COUNT(*) FROM compras
        WHERE price IS NOT NULL AND TRY_CAST(price AS DOUBLE) IS NULL)
        AS precos_invalidos,
    (SELECT COUNT(*) FROM por_categoria WHERE receita IS NULL)
        AS categorias_sem_receita
"""

_DESCRICAO_DIAGNOSTICO = {
    "produtos_duplicados": "linhas de product_id duplicado no catálogo (fica a primeira)",
    "produtos_sem_id": "produtos sem product_id no catálogo (não casam com nada)",
    "compras_sem_produto": "compras de produto fora do catálogo (fora da receita)",
    "compras_sem_categoria": "compras de produto sem categoria (fora da receita)",
    "compras_sem_preco": "compras sem price (não somam)",
    "precos_invalidos": "compras com price inválido (viram null, não somam)",
    "categorias_sem_receita": "categorias só com compras sem preço (receita conhecida 0.00)",
}


def _ler(spark: "SparkSession", diretorio: Path, nome_view: str, arquivo: str) -> "DataFrame":
    caminho = diretorio / arquivo
    if not caminho.exists():
        raise FileNotFoundError(f"{arquivo} não encontrado em {diretorio}")
    tabela = spark.read.parquet(str(caminho))
    faltando = [c for c in COLUNAS_EXIGIDAS[nome_view] if c not in tabela.columns]
    if faltando:
        raise ValueError(f"{arquivo} sem as colunas exigidas: {', '.join(faltando)}")
    return tabela


def registrar_views(spark: "SparkSession", diretorio: Path) -> None:
    """Lê os dois parquet e registra as views ``events`` e ``products``."""
    from pyspark.sql import functions as F

    _ler(spark, diretorio, "events", ARQUIVO_EVENTOS).createOrReplaceTempView("events")
    # _ordem: posição da linha no arquivo, para a deduplicação manter a primeira
    # (monotonically_increasing_id cresce com a partição e com a linha).
    (
        _ler(spark, diretorio, "products", ARQUIVO_PRODUTOS)
        .withColumn("_ordem", F.monotonically_increasing_id())
        .createOrReplaceTempView("products")
    )


def receita_por_categoria(spark: "SparkSession") -> list[tuple[str, float]]:
    """Executa a consulta do contrato e devolve ``[(categoria, receita)]`` em ordem."""
    linhas = spark.sql(CONSULTA_RECEITA_POR_CATEGORIA).collect()  # já agregado
    return [(linha["category"], linha["revenue"]) for linha in linhas]


def estrategia_de_join(spark: "SparkSession") -> str:
    """Lê o plano físico (``EXPLAIN``) e diz qual join o Spark escolheu."""
    plano = spark.sql(f"EXPLAIN {CONSULTA_RECEITA_POR_CATEGORIA}").collect()[0][0]
    for estrategia in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin"):
        if estrategia in plano:
            return estrategia
    return "desconhecida"


def diagnosticar(spark: "SparkSession") -> dict[str, int]:
    return spark.sql(CONSULTA_DIAGNOSTICO).collect()[0].asDict()


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    if not entrada.is_dir():
        raise NotADirectoryError(
            f"o estágio sql espera um diretório com {ARQUIVO_EVENTOS} e "
            f"{ARQUIVO_PRODUTOS}: {entrada}"
        )
    with sessao_spark("sql") as spark:
        registrar_views(spark, entrada)
        log.info("estratégia de join: %s", estrategia_de_join(spark))
        resultado = receita_por_categoria(spark)
        diagnostico = diagnosticar(spark)

    for chave, quantidade in diagnostico.items():
        if quantidade:
            log.warning("%d %s", quantidade, _DESCRICAO_DIAGNOSTICO[chave])
    log.info("%d categorias com receita", len(resultado))
    escrever_csv(
        saida, CABECALHO, [(categoria, formatar_2casas(total)) for categoria, total in resultado],
    )
