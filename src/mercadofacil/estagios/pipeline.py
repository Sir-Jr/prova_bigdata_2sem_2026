"""Estágio ``pipeline``: executa os estágios anteriores e grava o resumo.

- entrada: o **diretório bruto** com os arquivos da amostra;
- saída: ``pipeline_summary.json`` com exatamente 7 chaves (README, "Estágio
  ``pipeline``").

Fluxo::

    entrada ─ confere os 6 arquivos ─► nosql → nlp → ml → stream → rdd → sql → dw
                                        (cada um grava no diretório temporário;
                                         o dw lê o arquivo gravado pelo sql)
            ─ deriva as 7 chaves dos arquivos ─► pipeline_summary.json

Os estágios são chamados no mesmo processo, pelo ``estagios.carregar`` (o
mesmo caminho da CLI), e cada estágio Spark abre e encerra a sua sessão, como
quando roda isolado. A ordem segue o critério "falhar cedo e barato": os
estágios sem JVM primeiro, os quatro com Spark depois. A única dependência de
dados é ``sql → dw``. Decisões e medições em ``docs/DECISOES.md``.

Na falha de um estágio, o log diz qual quebrou, a exceção sobe até a CLI
(código 1) e nenhum arquivo é gravado: o resumo só é escrito no fim.
"""

from __future__ import annotations

import csv
import json
import logging
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mercadofacil import estagios
from mercadofacil.saida import escrever_json

log = logging.getLogger("mercadofacil.pipeline")

CODIFICACAO = "utf-8-sig"
ROTULOS_SENTIMENTO = ("neg", "neu", "pos")

# Arquivos do diretório bruto que algum estágio lê (o rdd lê o mesmo
# events.jsonl do stream), conferidos antes de executar qualquer estágio.
# Nomes literais, e não as constantes dos módulos: importar os estágios aqui
# carregaria pandas e scikit-learn antes da conferência e fora do relógio de
# cada estágio. O teste test_entradas_exigidas_batem_com_os_modulos garante
# que os nomes continuam iguais aos dos módulos.
ENTRADAS_EXIGIDAS: tuple[str, ...] = (
    "products.json",      # nosql.NOME_ARQUIVO
    "reviews.jsonl",      # nlp.NOME_ARQUIVO
    "features.parquet",   # ml.NOME_ARQUIVO
    "events.jsonl",       # stream.NOME_ARQUIVO e rdd.NOME_ARQUIVO
    "events.parquet",     # sql.ARQUIVO_EVENTOS
    "products.parquet",   # sql.ARQUIVO_PRODUTOS
)


@dataclass(frozen=True)
class Etapa:
    """Um estágio do pipeline e o nome do arquivo que ele grava."""

    estagio: str
    arquivo_saida: str
    # None: lê o diretório bruto; senão, o nome do estágio cuja saída é a entrada.
    le_saida_de: str | None = None


ETAPAS: tuple[Etapa, ...] = (
    Etapa("nosql", "catalog_query.json"),
    Etapa("nlp", "sentiment.csv"),
    Etapa("ml", "ml_metrics.json"),
    Etapa("stream", "event_counts.csv"),
    Etapa("rdd", "revenue_by_user.csv"),
    Etapa("sql", "revenue_by_category.csv"),
    Etapa("dw", "top_categories.csv", le_saida_de="sql"),
)


# ------------------------------------------------------------- entradas
def conferir_entradas(entrada: Path) -> None:
    """Falha antes de executar qualquer estágio se faltar algum arquivo."""
    if not entrada.is_dir():
        raise NotADirectoryError(
            f"o estágio pipeline espera o diretório bruto da amostra: {entrada}"
        )
    faltando = [nome for nome in ENTRADAS_EXIGIDAS if not (entrada / nome).is_file()]
    if faltando:
        raise FileNotFoundError(
            f"arquivos ausentes em {entrada}: {', '.join(faltando)}"
        )


# ------------------------------------------------------------- execução
def executar_etapas(entrada: Path, pasta: Path) -> dict[str, Path]:
    """Executa as etapas em ordem e devolve ``{estagio: arquivo gravado}``."""
    saidas: dict[str, Path] = {}
    inicio_total = time.perf_counter()
    for posicao, etapa in enumerate(ETAPAS, start=1):
        origem = entrada if etapa.le_saida_de is None else saidas[etapa.le_saida_de]
        destino = pasta / etapa.arquivo_saida
        log.info("estágio %d/%d '%s': iniciando", posicao, len(ETAPAS), etapa.estagio)
        inicio = time.perf_counter()
        try:
            # Pelo módulo (e não "from ... import carregar"): é o mesmo caminho
            # da CLI, e os testes conseguem trocar os estágios por falsos.
            estagios.carregar(etapa.estagio)(origem, destino)
            if not destino.is_file():
                raise RuntimeError(f"o estágio terminou sem gravar {destino.name}")
        except Exception:
            log.error(
                "estágio '%s' falhou após %.2f s; o resumo não será gravado",
                etapa.estagio, time.perf_counter() - inicio,
            )
            raise
        log.info(
            "estágio '%s': concluído em %.2f s", etapa.estagio, time.perf_counter() - inicio
        )
        saidas[etapa.estagio] = destino
    log.info("%d estágios concluídos em %.2f s", len(ETAPAS), time.perf_counter() - inicio_total)
    return saidas


# ------------------------------------------------------------- derivação
def _ler_linhas(arquivo: Path, colunas: tuple[str, ...]) -> list[dict[str, str]]:
    """Linhas de dados de um CSV (sem o cabeçalho; linhas vazias ignoradas)."""
    with arquivo.open(encoding=CODIFICACAO, newline="") as fonte:
        leitor = csv.DictReader(fonte)
        faltando = [c for c in colunas if c not in (leitor.fieldnames or [])]
        if faltando:
            raise ValueError(f"{arquivo.name} sem as colunas: {', '.join(faltando)}")
        return list(leitor)


def _ler_json(arquivo: Path) -> Any:
    with arquivo.open(encoding=CODIFICACAO) as fonte:
        return json.load(fonte)


def _contagem(valor: Any, origem: str) -> int:
    """Uma contagem: inteiro ≥ 0 (``bool`` recusado, por ser subclasse de int)."""
    if type(valor) is not int or valor < 0:
        raise ValueError(f"{origem}: contagem inválida: {valor!r}")
    return valor


def contagem_de_eventos(arquivo: Path) -> dict[str, int]:
    """``event_counts``: ``{event_type: int(count)}`` da saída do ``stream``."""
    return {
        linha["event_type"]: _contagem(int(linha["count"]), arquivo.name)
        for linha in _ler_linhas(arquivo, ("event_type", "count"))
    }


def produtos_por_categoria(arquivo: Path) -> dict[str, int]:
    """``products_por_categoria``: o objeto JSON do ``nosql``, com valores conferidos."""
    dados = _ler_json(arquivo)
    if not isinstance(dados, dict):
        raise ValueError(f"{arquivo.name} não contém um objeto JSON")
    return {categoria: _contagem(n, arquivo.name) for categoria, n in dados.items()}


def usuarios_com_receita(arquivo: Path) -> int:
    """``usuarios_com_receita``: nº de linhas de dados de ``revenue_by_user.csv``."""
    return len(_ler_linhas(arquivo, ("user_id", "revenue")))


def categorias_ranqueadas(arquivo: Path) -> list[str]:
    """``categorias_ranqueadas``: ``category`` em ordem de ``int(rank)``.

    Os ranks precisam ser exatamente 1..n, sem buraco nem repetição (o ``dw``
    usa ``ROW_NUMBER``). Assim a posição 0 da lista é a categoria de rank 1,
    que é a definição de ``top_category`` no contrato.
    """
    linhas = sorted(
        ((int(linha["rank"]), linha["category"])
         for linha in _ler_linhas(arquivo, ("category", "rank"))),
    )
    ranks = [rank for rank, _ in linhas]
    if ranks != list(range(1, len(ranks) + 1)):
        raise ValueError(f"{arquivo.name}: ranks deveriam ser 1..{len(ranks)}: {ranks}")
    return [categoria for _, categoria in linhas]


def acuracia(arquivo: Path) -> float:
    """``ml_accuracy``: o ``accuracy`` do ``ml`` como float."""
    valor = _ler_json(arquivo).get("accuracy")
    # bool é subclasse de int: True não pode virar 1.0.
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        raise ValueError(f"{arquivo.name}: accuracy inválida: {valor!r}")
    return float(valor)


def contagem_de_sentimentos(arquivo: Path) -> dict[str, int]:
    """``sentiment_counts``: sempre com ``neg``, ``neu`` e ``pos``."""
    contagem = dict.fromkeys(ROTULOS_SENTIMENTO, 0)
    for linha in _ler_linhas(arquivo, ("sentiment",)):
        rotulo = linha["sentiment"]
        if rotulo not in contagem:
            raise ValueError(f"{arquivo.name}: rótulo de sentimento desconhecido: {rotulo!r}")
        contagem[rotulo] += 1
    return contagem


def montar_resumo(saidas: dict[str, Path]) -> dict[str, Any]:
    """Deriva as 7 chaves do resumo a partir dos arquivos gravados."""
    ranking = categorias_ranqueadas(saidas["dw"])
    return {
        "event_counts": contagem_de_eventos(saidas["stream"]),
        "products_por_categoria": produtos_por_categoria(saidas["nosql"]),
        "usuarios_com_receita": usuarios_com_receita(saidas["rdd"]),
        "categorias_ranqueadas": ranking,
        "top_category": ranking[0] if ranking else None,  # rank 1 (conferido acima)
        "ml_accuracy": acuracia(saidas["ml"]),
        "sentiment_counts": contagem_de_sentimentos(saidas["nlp"]),
    }


# ------------------------------------------------------------- estágio
def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    conferir_entradas(entrada)
    # O diretório temporário é do pipeline: é apagado também na falha.
    with tempfile.TemporaryDirectory(prefix="mercadofacil-pipeline-") as tmp:
        resumo = montar_resumo(executar_etapas(entrada, Path(tmp)))
    if resumo["top_category"] is None:
        log.warning("nenhuma categoria ranqueada: top_category fica null")
    log.info(
        "resumo: %d tipos de evento, %d categorias ranqueadas, top_category=%s",
        len(resumo["event_counts"]), len(resumo["categorias_ranqueadas"]),
        resumo["top_category"],
    )
    escrever_json(saida, resumo)

