"""Estágio ``stream``: contagem de eventos por tipo com Spark Structured Streaming.

Contrato (README, "Kafka e Spark Streaming"):

- entrada: ``events.jsonl``; saída: ``event_counts.csv`` com cabeçalho
  ``event_type,count``, ordenado por ``event_type`` crescente;
- os eventos são consumidos como **fluxo**, não como lote; a saída é o
  resultado acumulado depois de consumir todo o arquivo.

Como o fluxo é montado, sem Kafka e sem rede::

    events.jsonl
      │ produtor: grava o arquivo em partes de 20 linhas numa pasta de chegada
      ▼                (cada parte faz o papel de um lote de mensagens que chega)
    pasta de chegada ──readStream (json, esquema explícito, 1 arquivo por trigger)──┐
                                                                                     │
      micro-batch 0, 1, 2, ...   groupBy(event_type).count()  (estado acumulado)   ◄┘
      │ writeStream: modo complete, trigger availableNow, checkpoint próprio
      ▼ foreachBatch: cada batch entrega a tabela acumulada inteira; fica a última
    contagem final ── ordenação por event_type (depois da query) ──► event_counts.csv

O trigger ``availableNow`` consome tudo o que está na pasta, respeitando
``maxFilesPerTrigger`` (vários micro-batches), e encerra a query sozinho.
"""

from __future__ import annotations

import logging
import os
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from mercadofacil.saida import escrever_csv
from mercadofacil.spark import sessao_spark

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

NOME_ARQUIVO = "events.jsonl"
CABECALHO = ("event_type", "count")

# Esquema explícito: uma fonte de streaming não infere esquema (os arquivos
# ainda podem nem ter chegado). Documenta o contrato do evento; a contagem
# só usa event_type.
ESQUEMA = (
    "event_id STRING, user_id BIGINT, product_id BIGINT, "
    "event_type STRING, price DOUBLE, ts BIGINT"
)

# Linhas por parte gravada pelo produtor. Pequeno de propósito: os 60 eventos
# da amostra chegam em 3 partes e são consumidos em 3 micro-batches.
LINHAS_POR_PARTE = 20

log = logging.getLogger("mercadofacil.stream")


@dataclass
class Lote:
    """Um micro-batch: quantos eventos entraram e a contagem acumulada até ele."""

    batch_id: int
    # None quando o progresso do batch já saiu do histórico do Spark
    # (spark.sql.streaming.numRecentProgressUpdates, padrão 100).
    eventos_lidos: int | None
    acumulado: dict[str | None, int]


@dataclass
class ResultadoFluxo:
    """Resultado da query: contagem final, linhas descartadas e os micro-batches."""

    contagens: dict[str, int]
    descartadas: int
    lotes: list[Lote] = field(default_factory=list)


# ------------------------------------------------------------------ produtor
def produzir_partes(arquivo: Path, pasta: Path, linhas_por_parte: int = LINHAS_POR_PARTE) -> int:
    """Produtor: grava ``arquivo`` em partes de ``linhas_por_parte`` linhas.

    Simula a chegada dos eventos em lotes, como mensagens de um tópico. As
    linhas são copiadas em bytes, sem alteração. Cada parte é gravada com
    nome temporário e renomeada no fim, para a fonte nunca ler uma parte
    incompleta. Devolve o número de partes.

    A fonte de arquivo do Spark consome as partes em ordem de **data de
    modificação**. Gravadas no mesmo instante, elas empatariam e a ordem de
    chegada ficaria arbitrária; por isso cada parte recebe um mtime 1 s depois
    da anterior, como mensagens chegando em sequência.
    """
    if linhas_por_parte < 1:
        raise ValueError("linhas_por_parte deve ser >= 1")
    pasta.mkdir(parents=True, exist_ok=True)

    partes = 0
    buffer: list[bytes] = []
    inicio_ns = time.time_ns()

    def gravar() -> None:
        nonlocal partes
        final = pasta / f"parte-{partes:05d}.jsonl"
        # O ponto inicial importa: a fonte de arquivo do Spark ignora arquivos
        # que começam com "." ou "_", então uma parte em gravação nunca é lida.
        temporario = pasta / f".{final.name}.tmp"
        temporario.write_bytes(b"".join(buffer))
        temporario.rename(final)
        chegada_ns = inicio_ns + partes * 1_000_000_000
        os.utime(final, ns=(chegada_ns, chegada_ns))
        partes += 1
        buffer.clear()

    with arquivo.open("rb") as origem:
        for linha in origem:
            buffer.append(linha)
            if len(buffer) == linhas_por_parte:
                gravar()
    if buffer:
        gravar()
    return partes


# ------------------------------------------------------------------ consumidor
def _tabela_acumulada(tabela: "DataFrame") -> dict[str | None, int]:
    """Lê a tabela de um micro-batch (chamada dentro do ``foreachBatch``).

    Modo complete: a tabela é o estado acumulado inteiro (uma linha por
    ``event_type``), não só o que chegou neste batch, então o ``collect`` é
    seguro. Uma exceção aqui interrompe a query e chega ao
    ``awaitTermination`` como ``StreamingQueryException``.
    """
    return {linha["event_type"]: linha["count"] for linha in tabela.collect()}


def consumir_fluxo(spark: "SparkSession", pasta: Path, checkpoint: Path) -> ResultadoFluxo:
    """Consome a pasta de chegada como fluxo e devolve a contagem acumulada."""
    eventos = (
        spark.readStream.schema(ESQUEMA)
        .option("maxFilesPerTrigger", 1)  # uma parte por micro-batch
        .json(str(pasta))                 # modo PERMISSIVE: linha inválida vira nulos
    )
    # event_type vazio é "sem tipo", como o nulo (regra comum do projeto):
    # NULLIF o manda para o grupo nulo, que sai do CSV com aviso.
    contagem = eventos.selectExpr("NULLIF(event_type, '') AS event_type").groupBy(
        "event_type"
    ).count()

    acumulados: list[tuple[int, dict[str | None, int]]] = []

    def ao_receber_lote(tabela: "DataFrame", batch_id: int) -> None:
        acumulados.append((batch_id, _tabela_acumulada(tabela)))

    query = (
        contagem.writeStream.queryName("contagem_eventos")
        .outputMode("complete")
        .option("checkpointLocation", str(checkpoint))
        .foreachBatch(ao_receber_lote)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    lidos = {p["batchId"]: p["numInputRows"] for p in query.recentProgress}
    lotes = [Lote(bid, lidos.get(bid), acc) for bid, acc in acumulados]

    final: dict[str | None, int] = dict(acumulados[-1][1]) if acumulados else {}
    descartadas = final.pop(None, 0)
    return ResultadoFluxo(
        contagens={str(tipo): total for tipo, total in final.items()},
        descartadas=descartadas,
        lotes=lotes,
    )


# ------------------------------------------------------------------ estágio
def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``events.jsonl`` ou o diretório que o contém."""
    if entrada.is_dir():
        arquivo = entrada / NOME_ARQUIVO
        if not arquivo.is_file():
            raise FileNotFoundError(f"{NOME_ARQUIVO} não encontrado em {entrada}")
        return arquivo
    return entrada


def _formatar(acumulado: dict[str | None, int]) -> str:
    return ", ".join(
        f"{tipo if tipo is not None else '<inválida>'}={total}"
        for tipo, total in sorted(acumulado.items(), key=lambda par: str(par[0]))
    )


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)

    # Pasta de chegada e checkpoint são temporários e próprios desta execução:
    # um checkpoint reaproveitado faria o Spark achar que já leu tudo.
    with tempfile.TemporaryDirectory(prefix="mercadofacil-stream-") as tmp:
        chegada = Path(tmp) / "chegada"
        partes = produzir_partes(arquivo, chegada)
        log.info("produtor: %d partes de até %d linhas", partes, LINHAS_POR_PARTE)
        with sessao_spark("stream") as spark:
            resultado = consumir_fluxo(spark, chegada, Path(tmp) / "checkpoint")

    for lote in resultado.lotes:
        log.info(
            "micro-batch %d: %s eventos lidos; acumulado: %s",
            lote.batch_id,
            "n/d" if lote.eventos_lidos is None else lote.eventos_lidos,
            _formatar(lote.acumulado),
        )
    if resultado.descartadas:
        log.warning(
            "%d linhas descartadas (JSON inválido ou event_type nulo, ausente ou "
            "vazio); ficam fora da contagem", resultado.descartadas,
        )

    # Ordenação depois da query: não é estado do fluxo, só formato de saída.
    escrever_csv(saida, CABECALHO, sorted(resultado.contagens.items()))
