"""Pipeline de verdade sobre a amostra, comparado com os estágios isolados.

O resumo do pipeline (estágios no mesmo processo) é comparado com as saídas
de cada estágio rodado isolado pela CLI, cada um com a sua própria sessão
Spark. Os valores esperados são lidos com pandas, sem usar as funções de
derivação do pipeline, para o teste não repetir a lógica que verifica.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pandas as pd
import pytest

from mercadofacil import cli

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"

ISOLADOS = {
    "stream": "event_counts.csv",
    "nosql": "catalog_query.json",
    "rdd": "revenue_by_user.csv",
    "sql": "revenue_by_category.csv",
    "ml": "ml_metrics.json",
    "nlp": "sentiment.csv",
}


def _csv(caminho: Path) -> pd.DataFrame:
    return pd.read_csv(caminho, dtype=str, keep_default_na=False, encoding="utf-8-sig")


@pytest.fixture(scope="module")
def execucao(tmp_path_factory: pytest.TempPathFactory) -> dict:
    """Roda o pipeline e, depois, cada estágio isolado (sobe o Spark várias vezes)."""
    pasta = tmp_path_factory.mktemp("ponta_a_ponta")
    resumo_arquivo = pasta / "pipeline_summary.json"

    registros: list[logging.LogRecord] = []
    coletor = logging.Handler()
    coletor.emit = registros.append  # type: ignore[method-assign]
    logger = logging.getLogger("mercadofacil.pipeline")
    logger.addHandler(coletor)
    try:
        codigo = cli.main(["pipeline", "--input", str(AMOSTRA),
                           "--output", str(resumo_arquivo)])
    finally:
        logger.removeHandler(coletor)
    assert codigo == 0

    isolados = pasta / "isolados"
    for estagio, nome in ISOLADOS.items():
        assert cli.main([estagio, "--input", str(AMOSTRA),
                         "--output", str(isolados / nome)]) == 0
    assert cli.main(["dw", "--input", str(isolados / "revenue_by_category.csv"),
                     "--output", str(isolados / "top_categories.csv")]) == 0

    return {
        "texto": resumo_arquivo.read_text(encoding="utf-8"),
        "resumo": json.loads(resumo_arquivo.read_text(encoding="utf-8")),
        "isolados": isolados,
        "mensagens": [r.getMessage() for r in registros],
    }


def test_resumo_tem_exatamente_as_sete_chaves(execucao: dict) -> None:
    assert sorted(execucao["resumo"]) == sorted([
        "event_counts", "products_por_categoria", "usuarios_com_receita",
        "categorias_ranqueadas", "top_category", "ml_accuracy", "sentiment_counts",
    ])


def test_arquivo_em_utf8_com_chaves_ordenadas(execucao: dict) -> None:
    texto = execucao["texto"]
    assert not texto.startswith("﻿")
    assert texto == json.dumps(execucao["resumo"], sort_keys=True, ensure_ascii=False,
                               indent=2) + "\n"


def test_event_counts_igual_ao_stream_isolado(execucao: dict) -> None:
    tabela = _csv(execucao["isolados"] / "event_counts.csv")
    esperado = {t: int(c) for t, c in zip(tabela["event_type"], tabela["count"])}
    assert execucao["resumo"]["event_counts"] == esperado
    assert esperado, "a amostra tem eventos"


def test_products_por_categoria_igual_ao_nosql_isolado(execucao: dict) -> None:
    esperado = json.loads((execucao["isolados"] / "catalog_query.json").read_text("utf-8"))
    assert execucao["resumo"]["products_por_categoria"] == esperado


def test_usuarios_com_receita_igual_ao_rdd_isolado(execucao: dict) -> None:
    tabela = _csv(execucao["isolados"] / "revenue_by_user.csv")
    assert execucao["resumo"]["usuarios_com_receita"] == len(tabela)
    assert type(execucao["resumo"]["usuarios_com_receita"]) is int


def test_ranking_e_top_category_iguais_ao_dw_isolado(execucao: dict) -> None:
    tabela = _csv(execucao["isolados"] / "top_categories.csv")
    tabela["rank"] = tabela["rank"].astype(int)
    esperado = tabela.sort_values("rank")["category"].tolist()
    resumo = execucao["resumo"]
    assert resumo["categorias_ranqueadas"] == esperado
    assert resumo["top_category"] == tabela.loc[tabela["rank"] == 1, "category"].item()


def test_ml_accuracy_igual_ao_ml_isolado(execucao: dict) -> None:
    esperado = json.loads((execucao["isolados"] / "ml_metrics.json").read_text("utf-8"))
    assert execucao["resumo"]["ml_accuracy"] == esperado["accuracy"]
    assert type(execucao["resumo"]["ml_accuracy"]) is float


def test_sentiment_counts_igual_ao_nlp_isolado(execucao: dict) -> None:
    contagem = _csv(execucao["isolados"] / "sentiment.csv")["sentiment"].value_counts()
    esperado = {r: int(contagem.get(r, 0)) for r in ("neg", "neu", "pos")}
    assert execucao["resumo"]["sentiment_counts"] == esperado


def test_log_registra_cada_estagio_e_o_total(execucao: dict) -> None:
    mensagens = execucao["mensagens"]
    for estagio in ("nosql", "nlp", "ml", "stream", "rdd", "sql", "dw"):
        assert any(m.startswith(f"estágio '{estagio}': concluído em") for m in mensagens), estagio
    assert any(m.startswith("7 estágios concluídos em") for m in mensagens)
