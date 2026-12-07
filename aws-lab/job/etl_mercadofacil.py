"""ETL da MercadoFacil: raw → silver + quarentena → gold.

O mesmo script roda em dois lugares (Decisão 8 do planejamento):

- **local**, no container da prova (Spark 3.5.1), com caminhos em disco;
- **AWS Glue 4.0** (Spark 3.3), lido do prefixo ``scripts/`` do bucket.

Uso::

    python etl_mercadofacil.py --raw <prefixo raw> --saida <prefixo de saída>

Na saída: ``silver/events`` (Parquet, partição ``ano_mes``), ``silver/products``,
``quarentena`` (partição ``base``), ``gold/receita_por_categoria``,
``gold/receita_mensal_por_categoria`` e ``_metricas`` (contagens em JSON).

Duas etapas (Decisão 9): a etapa 1 lê o raw e grava silver e quarentena; a
etapa 2 lê a silver **gravada** e grava a gold. A gold nunca lê o raw.

Sem ``awsglue``: no Glue, ``SparkSession.builder.getOrCreate()`` devolve a
sessão que o próprio Glue criou, e ``parse_known_args`` ignora os argumentos
que ele injeta (``--JOB_NAME``, ``--TempDir`` etc.). Sem dependência do pacote
``mercadofacil``: o script é autocontido. As regras estão em
``aws-lab/REGRAS_SILVER.md``; as decisões, em ``docs/DECISOES.md`` (Nuvem).
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

log = logging.getLogger("etl")

ARQUIVO_EVENTOS = "events.jsonl"
ARQUIVO_PRODUTOS = "products.parquet"
TIPOS_DE_EVENTO = ("view", "add_to_cart", "purchase")
COMPRA = "purchase"

# Preço guardado como decimal(12, 2): até 9.999.999.999,99.
PRECO_PRECISAO, PRECO_ESCALA = 12, 2
PRECO_MAXIMO = Decimal(10) ** (PRECO_PRECISAO - PRECO_ESCALA)
# Receita: o tipo que o próprio SUM dá a um decimal(12, 2), decimal(22, 2).
# Não estreitar: com o ANSI desligado (padrão no 3.3 e no 3.5), um cast que
# estoura vira null em silêncio (medido: 1.000.001 × 9.999.999.999,99 em
# decimal(18, 2) dá null).
RECEITA_PRECISAO = PRECO_PRECISAO + 10
LONG_MIN, LONG_MAX = -(2 ** 63), 2 ** 63 - 1
# Maior epoch que ainda cabe num datetime (9999-12-31T23:59:59Z).
TS_MAXIMO = 253_402_300_799

# Códigos de motivo, na ordem de prioridade: o primeiro presente vira o
# ``motivo`` da linha; ``motivos`` guarda todos. Lista fechada: um teste
# confere que a base suja aciona cada um e que o REGRAS_SILVER.md lista todos.
MOTIVOS_EVENTOS = (
    "JSON_INVALIDO",
    "EVENT_ID_AUSENTE", "EVENT_ID_INVALIDO",
    "USER_ID_AUSENTE", "USER_ID_INVALIDO",
    "PRODUCT_ID_AUSENTE", "PRODUCT_ID_INVALIDO",
    "EVENT_TYPE_AUSENTE", "EVENT_TYPE_FORA_DO_DOMINIO",
    "PRECO_AUSENTE", "PRECO_INVALIDO", "PRECO_NEGATIVO", "PRECO_MAIS_DE_2_CASAS",
    "TS_AUSENTE", "TS_INVALIDO",
    "EVENT_ID_DUPLICADO", "EVENT_ID_CONFLITANTE",
)
MOTIVOS_PRODUTOS = (
    "PRODUCT_ID_AUSENTE", "PRODUCT_ID_DUPLICADO", "CATEGORIA_AUSENTE",
    "PRECO_AUSENTE", "PRECO_INVALIDO", "PRECO_NEGATIVO", "PRECO_MAIS_DE_2_CASAS",
)

ESQUEMA_QUARENTENA = ("linha_original STRING, motivo STRING, motivos ARRAY<STRING>, "
                      "base STRING")

_INTEIRO = re.compile(r"[+-]?\d+")
_DECIMAL = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?")

# Tipo JSON de um campo, como o json.loads(parse_float=str, parse_int=str) o
# deixa: números chegam como texto exato, marcados para não se confundirem
# com strings.
AUSENTE, NULO, NUMERO_INT, NUMERO_FLOAT, TEXTO, BOOLEANO, OUTRO = (
    "ausente", "nulo", "int", "float", "str", "bool", "outro")


class _Numero(str):
    """Texto exato de um número JSON (distingue ``12.50`` de ``"12.50"``)."""

    def __new__(cls, texto: str, tipo: str) -> "_Numero":
        objeto = super().__new__(cls, texto)
        objeto.tipo = tipo  # type: ignore[attr-defined]
        return objeto


def _recusar_constante(nome: str) -> Any:
    raise ValueError(f"constante não JSON: {nome}")


def ler_objeto_json(linha: str) -> dict[str, Any] | None:
    """O objeto JSON da linha, com números como texto exato; ``None`` se não for objeto.

    ``NaN`` e ``Infinity`` sem aspas são recusados (não são JSON). O
    ``from_json`` do Spark não serve aqui: ele passa os números pelo Jackson e
    devolve ``12.50`` como ``12.5`` e ``1e2`` como ``100.0`` (medido no B11,
    igual no Spark 3.3 e no 3.5).
    """
    try:
        objeto = json.loads(
            linha,
            parse_int=lambda t: _Numero(t, NUMERO_INT),
            parse_float=lambda t: _Numero(t, NUMERO_FLOAT),
            parse_constant=_recusar_constante,
        )
    except ValueError:
        return None
    return objeto if isinstance(objeto, dict) else None


def tipo_de(objeto: dict[str, Any], campo: str) -> tuple[str, Any]:
    """``(tipo JSON, valor)`` de um campo do objeto."""
    if campo not in objeto:
        return AUSENTE, None
    valor = objeto[campo]
    if valor is None:
        return NULO, None
    if isinstance(valor, _Numero):
        return valor.tipo, str(valor)  # type: ignore[attr-defined]
    if isinstance(valor, bool):
        return BOOLEANO, valor
    if isinstance(valor, str):
        return TEXTO, valor
    return OUTRO, valor


# ------------------------------------------------------------- validadores
# Funções puras: (tipo, valor) → valor normalizado ou um código de motivo.
# Espelham o src/mercadofacil/normalizacao.py (o teste de paridade passa os
# mesmos casos pelos dois) e acrescentam o domínio: ids e ts cabem num long,
# ts ≥ 0, preço ≥ 0, no máximo 2 casas e dentro de decimal(12, 2).

def validar_inteiro(tipo: str, valor: Any, ausente: str, invalido: str,
                    minimo: int = LONG_MIN,
                    maximo: int = LONG_MAX) -> tuple[int | None, str | None]:
    """Inteiro: número inteiro, número com parte fracionária zero ou texto de dígitos."""
    if tipo in (AUSENTE, NULO):
        return None, ausente
    if tipo == NUMERO_INT:
        numero = int(valor)
    elif tipo == NUMERO_FLOAT:
        try:
            decimal = Decimal(valor)
        except InvalidOperation:
            return None, invalido
        if not decimal.is_finite() or decimal != decimal.to_integral_value():
            return None, invalido
        numero = int(decimal)
    elif tipo == TEXTO and _INTEIRO.fullmatch(valor.strip()):
        numero = int(valor.strip())
    else:
        return None, invalido
    if not minimo <= numero <= maximo:
        return None, invalido
    return numero, None


def validar_preco(tipo: str, valor: Any) -> tuple[str | None, list[str]]:
    """Preço como texto com 2 casas (``"12.50"``) ou a lista de motivos.

    A regra de casas olha o **valor**: ``12.340`` é ``12.34`` e passa;
    ``12.345`` não. ``1e2`` é ``100`` e passa.
    """
    if tipo in (AUSENTE, NULO):
        return None, ["PRECO_AUSENTE"]
    if tipo in (NUMERO_INT, NUMERO_FLOAT):
        texto = valor
    elif tipo == TEXTO and _DECIMAL.fullmatch(valor.strip()):
        texto = valor.strip()
    else:
        return None, ["PRECO_INVALIDO"]
    try:
        decimal = Decimal(texto)
    except InvalidOperation:
        return None, ["PRECO_INVALIDO"]
    if not decimal.is_finite() or abs(decimal) >= PRECO_MAXIMO:
        return None, ["PRECO_INVALIDO"]
    motivos = []
    if decimal < 0:
        motivos.append("PRECO_NEGATIVO")
    if decimal != decimal.quantize(Decimal("0.01")):
        motivos.append("PRECO_MAIS_DE_2_CASAS")
    if motivos:
        return None, motivos
    # "+ 0" tira o sinal do zero: -0.0 sai "0.00", não "-0.00".
    return f"{decimal.quantize(Decimal('0.01')) + 0}", []


def ano_mes(ts: int) -> str:
    """``"AAAA-MM"`` do epoch em UTC (independe do fuso da sessão)."""
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m")


def validar_evento(linha: str) -> dict[str, Any]:
    """Valida uma linha do ``events.jsonl``; devolve campos normalizados e motivos."""
    # BOM no início do arquivo (regra dos estágios: utf-8-sig) não é dado.
    objeto = ler_objeto_json(linha.lstrip("\ufeff"))
    vazio: dict[str, Any] = {c: None for c in (
        "event_id", "user_id", "product_id", "event_type", "price", "ts", "ano_mes",
        "conteudo")}
    if objeto is None:
        return {**vazio, "motivos": ["JSON_INVALIDO"]}

    motivos: list[str] = []
    tipo, valor = tipo_de(objeto, "event_id")
    event_id = None
    if tipo in (AUSENTE, NULO) or (tipo == TEXTO and not valor.strip()):
        motivos.append("EVENT_ID_AUSENTE")
    elif tipo != TEXTO:
        motivos.append("EVENT_ID_INVALIDO")  # número não vira texto (regra do review_id)
    else:
        # Sem padronizar (mesma regra do event_type e do review_id do nlp):
        # " evt-1" é guardado como está e é outro id que "evt-1".
        event_id = valor

    ids = {}
    for campo, prefixo in (("user_id", "USER_ID"), ("product_id", "PRODUCT_ID")):
        ids[campo], motivo = validar_inteiro(*tipo_de(objeto, campo),
                                             f"{prefixo}_AUSENTE", f"{prefixo}_INVALIDO")
        if motivo:
            motivos.append(motivo)

    tipo, valor = tipo_de(objeto, "event_type")
    event_type = None
    if tipo in (AUSENTE, NULO) or (tipo == TEXTO and not valor):
        motivos.append("EVENT_TYPE_AUSENTE")
    elif tipo != TEXTO or valor not in TIPOS_DE_EVENTO:
        motivos.append("EVENT_TYPE_FORA_DO_DOMINIO")
    else:
        event_type = valor

    price, motivos_preco = validar_preco(*tipo_de(objeto, "price"))
    motivos.extend(motivos_preco)

    ts, motivo = validar_inteiro(*tipo_de(objeto, "ts"), "TS_AUSENTE", "TS_INVALIDO",
                                 minimo=0, maximo=TS_MAXIMO)
    if motivo:
        motivos.append(motivo)

    if motivos:
        return {**vazio, "motivos": ordenar_motivos(motivos, MOTIVOS_EVENTOS)}
    campos = {"event_id": event_id, "user_id": ids["user_id"],
              "product_id": ids["product_id"], "event_type": event_type,
              "price": price, "ts": ts}
    # Conteúdo normalizado: duas cópias com o mesmo conteúdo são retransmissão;
    # com conteúdo diferente, conflito.
    return {**campos, "ano_mes": ano_mes(ts),
            "conteudo": json.dumps(campos, sort_keys=True), "motivos": []}


def validar_produto(product_id: Any, category: Any, price: Any) -> dict[str, Any]:
    """Valida os campos tipados de um produto do Parquet."""
    motivos = []
    if product_id is None:
        motivos.append("PRODUCT_ID_AUSENTE")
    # Mesma regra do sql: só nula ou "" fica fora (sem padronizar espaços).
    if category is None or category == "":
        motivos.append("CATEGORIA_AUSENTE")
    if price is None:
        preco, motivos_preco = None, ["PRECO_AUSENTE"]
    elif isinstance(price, float) and not math.isfinite(price):
        preco, motivos_preco = None, ["PRECO_INVALIDO"]
    elif isinstance(price, float):
        # repr() de um double é o menor texto que volta ao mesmo double.
        preco, motivos_preco = validar_preco(NUMERO_FLOAT, repr(price))
    else:  # decimal ou inteiro: o texto exato, sem passar por float
        preco, motivos_preco = validar_preco(NUMERO_FLOAT, str(price))
    motivos.extend(motivos_preco)
    return {"price": preco, "motivos": ordenar_motivos(motivos, MOTIVOS_PRODUTOS)}


def ordenar_motivos(motivos: list[str], ordem: tuple[str, ...]) -> list[str]:
    """Motivos sem repetição, na ordem de prioridade."""
    return sorted(set(motivos), key=ordem.index)


# ------------------------------------------------------------- Spark
def _esquemas() -> dict[str, Any]:
    from pyspark.sql import types as T

    return {
        "evento": T.StructType([
            T.StructField("event_id", T.StringType()),
            T.StructField("user_id", T.LongType()),
            T.StructField("product_id", T.LongType()),
            T.StructField("event_type", T.StringType()),
            T.StructField("price", T.StringType()),
            T.StructField("ts", T.LongType()),
            T.StructField("ano_mes", T.StringType()),
            T.StructField("conteudo", T.StringType()),
            T.StructField("motivos", T.ArrayType(T.StringType())),
        ]),
        "produto": T.StructType([
            T.StructField("price", T.StringType()),
            T.StructField("motivos", T.ArrayType(T.StringType())),
        ]),
    }


def _udf_evento(linha: str) -> tuple[Any, ...]:
    r = validar_evento(linha)
    return (r["event_id"], r["user_id"], r["product_id"], r["event_type"], r["price"],
            r["ts"], r["ano_mes"], r["conteudo"], r["motivos"])


def _udf_produto(product_id: Any, category: Any, price: Any) -> tuple[Any, ...]:
    r = validar_produto(product_id, category, price)
    return (r["price"], r["motivos"])


def _caminho(base: str, *partes: str) -> str:
    return "/".join([base.rstrip("/"), *partes])


def classificar_eventos(spark: Any, raw: str) -> tuple[Any, dict[str, int]]:
    """Eventos com ``destino`` e motivos, e as contagens da **fonte** (registros e linhas vazias).

    As contagens da fonte saem da leitura do texto, antes de qualquer
    validação: é contra elas que o invariante é conferido.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    udf = F.udf(_udf_evento, _esquemas()["evento"])
    linhas = spark.read.text(_caminho(raw, ARQUIVO_EVENTOS))
    vazia = F.trim(F.col("value")) == ""
    # Linha vazia não é registro (regra dos estágios). Uma ação para as duas contagens.
    fonte = linhas.agg(F.count(F.lit(1)).alias("linhas"),
                       F.sum(F.when(vazia, 1).otherwise(0)).alias("vazias")).first()
    contagem_fonte = {"linhas_vazias": int(fonte["vazias"] or 0),
                      "registros_raw": int(fonte["linhas"]) - int(fonte["vazias"] or 0)}

    lidos = (linhas.where(~vazia)
             .select(F.col("value").alias("linha_original"), udf("value").alias("r"))
             .select("linha_original", "r.*"))

    # Duplicatas só entre linhas válidas (a inválida já tem o próprio motivo).
    por_id = Window.partitionBy("event_id")
    validos = (lidos.where(F.size("motivos") == 0)
               .withColumn("_versoes", F.size(F.collect_set("conteudo").over(por_id)))
               .withColumn("_n", F.row_number().over(por_id.orderBy("linha_original"))))
    motivo_dup = (F.when(F.col("_versoes") > 1, F.array(F.lit("EVENT_ID_CONFLITANTE")))
                  .when(F.col("_n") > 1, F.array(F.lit("EVENT_ID_DUPLICADO")))
                  .otherwise(F.array().cast(T.ArrayType(T.StringType()))))
    validos = validos.withColumn("motivos", motivo_dup).drop("_versoes", "_n")

    todos = validos.unionByName(lidos.where(F.size("motivos") > 0))
    return todos.withColumn(
        "destino", F.when(F.size("motivos") == 0, "silver").otherwise("quarentena")), \
        contagem_fonte


def ler_produtos(spark: Any, raw: str) -> Any:
    """Lê o Parquet e confere o esquema: tipos errados param o job (mudança de esquema)."""
    from pyspark.sql import types as T

    produtos = spark.read.parquet(_caminho(raw, ARQUIVO_PRODUTOS))
    tipos = {campo.name: campo.dataType for campo in produtos.schema.fields}
    esperado = {
        "product_id": (T.LongType, T.IntegerType, T.ShortType),
        "category": (T.StringType,),
        "price": (T.DoubleType, T.FloatType, T.DecimalType, T.LongType, T.IntegerType),
    }
    erros = [f"{c}: {tipos.get(c)}" for c, aceitos in esperado.items()
             if not isinstance(tipos.get(c), aceitos)]
    if erros:
        raise ValueError(f"{ARQUIVO_PRODUTOS} com esquema inesperado ({'; '.join(erros)})")
    return produtos


def classificar_produtos(spark: Any, raw: str) -> Any:
    """Produtos com ``destino`` e motivos; product_id repetido: fica o primeiro do arquivo.

    Mesma regra e mesmo mecanismo do estágio ``sql`` (``ROW_NUMBER`` sobre a
    posição): a deduplicação vem **antes** da validação, como lá, para a gold
    atribuir a receita à mesma categoria que o ``sql``.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    produtos = ler_produtos(spark, raw).withColumn("_ordem", F.monotonically_increasing_id())
    udf = F.udf(_udf_produto, _esquemas()["produto"])
    n = F.row_number().over(Window.partitionBy("product_id").orderBy("_ordem"))
    colunas = [c for c in ("product_id", "category", "brand", "price", "title")
               if c in produtos.columns]
    classificados = (
        produtos.withColumn("_n", F.when(F.col("product_id").isNull(), F.lit(1)).otherwise(n))
        .withColumn("r", udf("product_id", "category", "price"))
        .withColumn("motivos", F.when(F.col("_n") > 1, F.array_union(
            F.array(F.lit("PRODUCT_ID_DUPLICADO")), F.col("r.motivos")))
            .otherwise(F.col("r.motivos")))
        # ignoreNullFields=false: sem isso o to_json omite a chave de um campo
        # nulo, e a linha original não mostraria que a coluna existia e era nula.
        .withColumn("linha_original", F.to_json(F.struct(*colunas),
                                                {"ignoreNullFields": "false"}))
        .withColumn("price_validado", F.col("r.price"))
    )
    return classificados.withColumn(
        "destino", F.when(F.size("motivos") == 0, "silver").otherwise("quarentena"))


def _quarentena(df: Any, base: str) -> Any:
    from pyspark.sql import functions as F

    return df.where(F.col("destino") == "quarentena").select(
        F.lit(base).alias("base"), "linha_original",
        F.col("motivos")[0].alias("motivo"), "motivos")


def _contagens(df: Any) -> dict[str, Any]:
    """Uma ação: contagens por destino e por motivo principal."""
    from pyspark.sql import functions as F

    linhas = (df.select("destino", F.col("motivos")[0].alias("motivo"))
              .groupBy("destino", "motivo").count().collect())
    por_destino: dict[str, int] = {"silver": 0, "quarentena": 0}
    por_motivo: dict[str, int] = {}
    for linha in linhas:
        por_destino[linha["destino"]] += linha["count"]
        if linha["motivo"]:
            por_motivo[linha["motivo"]] = linha["count"]
    return {**por_destino, "por_motivo": dict(sorted(por_motivo.items()))}


def _conferir(base: str, registros_raw: int, silver: int, quarentena: int,
              momento: str) -> None:
    if registros_raw != silver + quarentena:
        raise RuntimeError(
            f"invariante violado em {base} ({momento}): {registros_raw} registros no raw "
            f"≠ {silver} silver + {quarentena} quarentena")


def etapa_silver(spark: Any, raw: str, saida: str) -> dict[str, Any]:
    """Etapa 1: raw → silver + quarentena.

    O invariante ``registros no raw = silver + quarentena`` é conferido duas
    vezes: antes de gravar (raw contado da fonte × classificação) e depois
    (silver e quarentena relidas do que foi gravado). Se não fechar, o job
    falha. A classificação fica em cache (persist) para não ser recalculada a
    cada ação.
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    eventos, fonte_eventos = classificar_eventos(spark, raw)
    eventos = eventos.persist(StorageLevel.MEMORY_AND_DISK)
    produtos = classificar_produtos(spark, raw).persist(StorageLevel.MEMORY_AND_DISK)
    fonte_produtos = {"registros_raw": ler_produtos(spark, raw).count()}

    metricas = {"events": {**fonte_eventos, **_contagens(eventos)},
                "products": {**fonte_produtos, **_contagens(produtos)}}
    for base, m in metricas.items():
        _conferir(base, m["registros_raw"], m["silver"], m["quarentena"], "antes de gravar")
        log.info("%s: %d registros = %d silver + %d quarentena %s", base,
                 m["registros_raw"], m["silver"], m["quarentena"], m["por_motivo"])

    silver_eventos = eventos.where(F.col("destino") == "silver").select(
        "event_id", "user_id", "product_id", "event_type",
        F.col("price").cast(f"decimal({PRECO_PRECISAO},{PRECO_ESCALA})").alias("price"),
        "ts", "ano_mes")
    (silver_eventos.repartition("ano_mes").write.mode("overwrite")
     .partitionBy("ano_mes").parquet(_caminho(saida, "silver", "events")))

    silver_produtos = produtos.where(F.col("destino") == "silver").select(
        "product_id", "category", *[c for c in ("brand", "title") if c in produtos.columns],
        F.col("price_validado").cast(f"decimal({PRECO_PRECISAO},{PRECO_ESCALA})")
        .alias("price"))
    silver_produtos.coalesce(1).write.mode("overwrite").parquet(
        _caminho(saida, "silver", "products"))

    quarentena = _quarentena(eventos, "events").unionByName(_quarentena(produtos, "products"))
    (quarentena.repartition("base").write.mode("overwrite")
     .partitionBy("base").parquet(_caminho(saida, "quarentena")))

    eventos.unpersist()
    produtos.unpersist()

    # Depois de gravar: o que está no disco (ou no S3) fecha a conta?
    # Esquema explícito: com a quarentena vazia só existe o _SUCCESS, e a
    # inferência falharia.
    gravada = spark.read.schema(ESQUEMA_QUARENTENA).parquet(_caminho(saida, "quarentena"))
    por_base = {r["base"]: r["count"] for r in gravada.groupBy("base").count().collect()}
    for base, tabela in (("events", "events"), ("products", "products")):
        silver = spark.read.parquet(_caminho(saida, "silver", tabela)).count()
        _conferir(base, metricas[base]["registros_raw"], silver, por_base.get(base, 0),
                  "depois de gravar")
    return metricas


def gravar_copia_sem_particao(spark: Any, saida: str, destino: str) -> dict[str, int]:
    """Grava a silver de eventos de novo, **sem partição**, para a comparação no Athena.

    Lê a silver **gravada** (os mesmos dados) e escreve com o mesmo motor, o
    mesmo formato e a mesma compressão (Parquet snappy, padrão do Spark), em
    ``k`` arquivos, com ``k`` = nº de arquivos da versão particionada. Assim,
    a única diferença entre as duas tabelas é a partição: aqui, cada arquivo
    mistura todos os meses (``repartition`` round-robin), e o ``ano_mes`` é
    uma coluna comum. Um CTAS no Athena mudaria mais de um fator (compressão
    padrão GZIP) e cria no máximo 100 partições.
    """
    from pyspark.sql import functions as F

    particionada = spark.read.parquet(_caminho(saida, "silver", "events"))
    arquivos = len(particionada.inputFiles())
    copia = particionada.withColumn("ano_mes", F.col("ano_mes").cast("string"))
    copia.repartition(arquivos).write.mode("overwrite").parquet(destino)
    gravada = spark.read.parquet(destino)
    resultado = {"arquivos": len(gravada.inputFiles()), "registros": gravada.count()}
    log.info("cópia sem partição em %s: %d registros em %d arquivos (a particionada tem "
             "%d arquivos)", destino, resultado["registros"], resultado["arquivos"], arquivos)
    return resultado


def etapa_gold(spark: Any, saida: str) -> dict[str, Any]:
    """Etapa 2: silver gravada → 2 tabelas gold.

    Receita por categoria com a regra de cálculo do estágio ``sql``: compras
    (``event_type = 'purchase'``) no join com o catálogo deduplicado, categoria
    não vazia (garantida pela silver), soma do preço por categoria. A soma é
    em decimal, exata; o ``sql`` soma em double e arredonda na saída.
    """
    from pyspark.sql import functions as F

    eventos = spark.read.parquet(_caminho(saida, "silver", "events"))
    produtos = spark.read.parquet(_caminho(saida, "silver", "products"))
    compras = (eventos.where(F.col("event_type") == COMPRA)
               .join(produtos.select("product_id", "category"), "product_id", "left"))
    sem_produto = compras.where(F.col("category").isNull()).count()
    compras = compras.where(F.col("category").isNotNull())
    receita = F.sum("price")  # decimal(22, 2), sem cast (ver RECEITA_PRECISAO)

    por_categoria = (compras.groupBy("category")
                     .agg(receita.alias("revenue"), F.count(F.lit(1)).alias("compras"))
                     .orderBy("category"))
    por_categoria.coalesce(1).write.mode("overwrite").parquet(
        _caminho(saida, "gold", "receita_por_categoria"))

    mensal = (compras.groupBy("ano_mes", "category")
              .agg(receita.alias("revenue"), F.count(F.lit(1)).alias("compras"))
              .withColumn("ticket_medio",
                          F.round(F.col("revenue") / F.col("compras"), 2)
                          .cast(f"decimal({RECEITA_PRECISAO},2)"))
              .orderBy("ano_mes", "category"))
    mensal.coalesce(1).write.mode("overwrite").parquet(
        _caminho(saida, "gold", "receita_mensal_por_categoria"))

    if sem_produto:
        log.warning("%d compras de produto fora da silver de produtos ficam fora da gold",
                    sem_produto)
    return {"compras_sem_produto": sem_produto,
            "receita_por_categoria": por_categoria.count(),
            "receita_mensal_por_categoria": mensal.count()}


def gravar_metricas(spark: Any, saida: str, metricas: dict[str, Any]) -> None:
    texto = json.dumps(metricas, sort_keys=True, ensure_ascii=False)
    (spark.createDataFrame([(texto,)], "value string").coalesce(1)
     .write.mode("overwrite").text(_caminho(saida, "_metricas")))
    print(texto)  # vai para o log do Glue (CloudWatch) e para o terminal local


def _argumentos(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ETL raw → silver → gold da MercadoFacil")
    parser.add_argument("--raw", required=True, help="prefixo com events.jsonl e products.parquet")
    parser.add_argument("--saida", required=True, help="prefixo de saída das camadas")
    parser.add_argument("--copia-sem-particao", default=None,
                        help="opcional: prefixo para gravar a silver de eventos sem partição "
                             "(comparação de organização física no Athena)")
    args, ignorados = parser.parse_known_args(argv)
    if ignorados:
        log.info("argumentos ignorados (injetados pelo Glue): %s", " ".join(ignorados))
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="[etl] %(levelname)s: %(message)s",
                        stream=sys.stderr)
    args = _argumentos(argv)
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName("etl-mercadofacil")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    metricas = etapa_silver(spark, args.raw, args.saida)
    if args.copia_sem_particao:
        metricas["copia_sem_particao"] = gravar_copia_sem_particao(
            spark, args.saida, args.copia_sem_particao)
    metricas["gold"] = etapa_gold(spark, args.saida)
    gravar_metricas(spark, args.saida, metricas)
    return 0


if __name__ == "__main__":
    # Só levanta SystemExit quando há erro: um SystemExit(0) poderia ser lido
    # como falha pelo Glue (não confirmado; conferir na primeira execução).
    codigo = main()
    if codigo:
        sys.exit(codigo)
