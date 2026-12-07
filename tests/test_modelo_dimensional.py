"""Testes do modelo dimensional (docs/modelo-dimensional.sql) no SQLite.

O que estes testes provam: o DDL executa; PK, FK, UNIQUE e CHECK são
aplicados; a carga da amostra respeita o esquema; e a consulta analítica dá o
mesmo resultado que um cálculo independente em pandas.

O que **não** provam: os tipos. O SQLite usa afinidade de tipo: DECIMAL(12,2)
vira REAL e um INTEGER aceita texto. ``test_sqlite_nao_prova_os_tipos`` deixa
isso explícito, e o dinheiro é comparado em centavos.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

RAIZ = Path(__file__).resolve().parents[1]
AMOSTRA = RAIZ / "data" / "amostra"
ARQUIVO_SQL = RAIZ / "docs" / "modelo-dimensional.sql"
MARCADOR = "-- ============================================================= CONSULTA ANALÍTICA"
VALIDO_ATE = "9999-12-31 00:00:00"
FORMATO_TS = "%Y-%m-%d %H:%M:%S"  # literal TIMESTAMP do SQL ANSI
TIPOS = ("view", "add_to_cart", "purchase")


def _partes() -> tuple[str, str]:
    texto = ARQUIVO_SQL.read_text(encoding="utf-8")
    assert texto.count(MARCADOR) == 1
    ddl, consulta = texto.split(MARCADOR)
    return ddl, consulta


def _data(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=timezone.utc)


def _carregar(con: sqlite3.Connection) -> None:
    """ETL da amostra para o esquema estrela (primeira carga do SCD 2)."""
    eventos = pd.read_parquet(AMOSTRA / "events.parquet")
    produtos = pd.read_parquet(AMOSTRA / "products.parquet")
    reviews = pd.read_json(AMOSTRA / "reviews.jsonl", lines=True, dtype={"review_id": str})

    datas = sorted({_data(int(ts)).date() for ts in eventos["ts"]})
    con.executemany(
        "INSERT INTO dim_tempo VALUES (?, ?, ?, ?, ?, ?)",
        [(int(d.strftime("%Y%m%d")), d.isoformat(), d.year, d.month, d.day, d.isoweekday())
         for d in datas],
    )
    # Primeira carga: valido_de = instante do primeiro evento da fonte.
    inicio = _data(int(eventos["ts"].min())).strftime(FORMATO_TS)
    sk_produto = {}
    for sk, p in enumerate(produtos.sort_values("product_id").itertuples(), start=1):
        sk_produto[p.product_id] = sk
        con.execute(
            "INSERT INTO dim_produto VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
            (sk, int(p.product_id), p.category, p.brand, p.title, float(p.price),
             inicio, VALIDO_ATE),
        )
    sk_usuario = {u: sk for sk, u in enumerate(sorted(eventos["user_id"].unique()), start=1)}
    con.executemany("INSERT INTO dim_usuario VALUES (?, ?)",
                    [(sk, int(u)) for u, sk in sk_usuario.items()])
    con.executemany("INSERT INTO dim_tipo_evento VALUES (?, ?, ?)",
                    [(i, t, i) for i, t in enumerate(TIPOS, start=1)])

    for e in eventos.itertuples():
        momento = _data(int(e.ts))
        chaves = (int(momento.strftime("%Y%m%d")), sk_produto[e.product_id],
                  sk_usuario[e.user_id])
        con.execute(
            "INSERT INTO fato_evento VALUES (?, ?, ?, ?, ?, ?, ?, 1)",
            (e.event_id, *chaves, TIPOS.index(e.event_type) + 1,
             momento.strftime(FORMATO_TS), float(e.price)),
        )
        if e.event_type == "purchase":
            con.execute("INSERT INTO fato_compra VALUES (?, ?, ?, ?, ?)",
                        (e.event_id, *chaves, float(e.price)))
    con.executemany(
        "INSERT INTO fato_avaliacao VALUES (?, ?, ?)",
        [(r.review_id, sk_produto[r.product_id], int(r.rating)) for r in reviews.itertuples()],
    )


@pytest.fixture()
def con() -> Iterator[sqlite3.Connection]:
    conexao = sqlite3.connect(":memory:")
    conexao.execute("PRAGMA foreign_keys = ON")
    conexao.executescript(_partes()[0])
    yield conexao
    conexao.close()


# ------------------------------------------------------------------ esquema
def test_ddl_cria_a_constelacao(con: sqlite3.Connection) -> None:
    tabelas = {n for (n,) in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert tabelas == {"dim_tempo", "dim_produto", "dim_usuario", "dim_tipo_evento",
                       "fato_evento", "fato_compra", "fato_avaliacao"}


def test_chaves_e_restricoes_sao_aplicadas(con: sqlite3.Connection) -> None:
    _carregar(con)
    casos = [
        # PK duplicada na dimensão
        "INSERT INTO dim_usuario VALUES (1, 99999)",
        # chave natural repetida (UNIQUE)
        "INSERT INTO dim_usuario VALUES (999, 1000)",
        # FK órfã: produto inexistente
        "INSERT INTO fato_avaliacao VALUES ('r-x', 9999, 3)",
        # CHECK: rating fora de 1..5
        "INSERT INTO fato_avaliacao VALUES ('r-y', 1, 6)",
        # SCD 2: a mesma versão (product_id, valido_de) duas vezes
        "INSERT INTO dim_produto SELECT 9999, product_id, category, brand, title, "
        "preco_catalogo, valido_de, valido_ate, atual FROM dim_produto LIMIT 1",
    ]
    for comando in casos:
        with pytest.raises(sqlite3.IntegrityError):
            con.execute(comando)


def test_carga_da_amostra_fecha_as_contagens(con: sqlite3.Connection) -> None:
    _carregar(con)
    contar = lambda t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]  # noqa: E731
    assert (contar("fato_evento"), contar("fato_compra"), contar("fato_avaliacao")) == (60, 6, 15)
    assert (contar("dim_produto"), contar("dim_tipo_evento")) == (10, 3)
    # Receita da fato_compra = receita do estágio sql (1816.26 na amostra).
    receita = con.execute("SELECT SUM(valor_compra) FROM fato_compra").fetchone()[0]
    assert round(receita * 100) == 181626


# ------------------------------------------------------------------ consulta
def _oraculo() -> pd.DataFrame:
    eventos = pd.read_parquet(AMOSTRA / "events.parquet")
    produtos = pd.read_parquet(AMOSTRA / "products.parquet")[["product_id", "category"]]
    tabela = eventos.merge(produtos, on="product_id")
    contagem = pd.crosstab(tabela["category"], tabela["event_type"]).reindex(
        columns=list(TIPOS), fill_value=0)
    compras = tabela[tabela["event_type"] == "purchase"].groupby("category")["price"]
    resultado = pd.DataFrame({
        "visualizacoes": contagem["view"], "carrinhos": contagem["add_to_cart"],
        "compras": contagem["purchase"],
        "conversao_pct": 100 * contagem["purchase"] / contagem["view"],
        "receita": compras.sum(), "ticket_medio": compras.mean(),
    }).fillna({"receita": 0.0})
    return resultado


def test_consulta_analitica_contra_pandas(con: sqlite3.Connection) -> None:
    _carregar(con)
    cursor = con.execute(_partes()[1])
    colunas = [d[0] for d in cursor.description]
    linhas = [dict(zip(colunas, linha)) for linha in cursor.fetchall()]
    oraculo = _oraculo()

    assert sorted(l["category"] for l in linhas) == sorted(oraculo.index)
    for linha in linhas:
        esperado = oraculo.loc[linha["category"]]
        for medida in ("visualizacoes", "carrinhos", "compras"):
            assert linha[medida] == esperado[medida], (linha["category"], medida)
        for medida in ("conversao_pct", "receita", "ticket_medio"):
            if pd.isna(esperado[medida]):
                assert linha[medida] is None
            else:  # ROUND do SQLite (meio para longe do zero) × valor exato
                assert abs(linha[medida] - esperado[medida]) <= 0.005 + 1e-9, medida
    conversoes = [l["conversao_pct"] for l in linhas]
    assert conversoes == sorted(conversoes, reverse=True)


def test_ticket_medio_sem_zeros_da_navegacao(con: sqlite3.Connection) -> None:
    """Por que a fato_compra existe: um AVG sobre todos os eventos subestima."""
    _carregar(con)
    na_compra = con.execute("SELECT AVG(valor_compra) FROM fato_compra").fetchone()[0]
    distraido = con.execute(
        "SELECT AVG(CASE WHEN t.event_type = 'purchase' THEN f.preco_evento ELSE 0 END) "
        "FROM fato_evento f JOIN dim_tipo_evento t USING (sk_tipo_evento)"
    ).fetchone()[0]
    assert distraido == pytest.approx(na_compra * 6 / 60)


def test_sqlite_nao_prova_os_tipos(con: sqlite3.Connection) -> None:
    """Limite declarado: afinidade de tipo. DECIMAL vira REAL; INTEGER aceita texto."""
    _carregar(con)
    assert con.execute("SELECT typeof(preco_catalogo) FROM dim_produto LIMIT 1").fetchone() \
        == ("real",)
    con.execute("INSERT INTO dim_usuario VALUES (500, 'não é inteiro')")
    assert con.execute("SELECT typeof(user_id) FROM dim_usuario WHERE sk_usuario = 500") \
        .fetchone() == ("text",)


# ------------------------------------------------------------------ SCD tipo 2
# Busca da versão vigente no instante do evento (modelo-dimensional.md §3).
BUSCA_VERSAO = """
SELECT e.event_id, COUNT(p.sk_produto) AS versoes, MIN(p.category) AS category
FROM eventos_fonte e
LEFT JOIN dim_produto p
  ON p.product_id = e.product_id
 AND p.valido_de <= e.ts AND e.ts < p.valido_ate
GROUP BY e.event_id ORDER BY e.event_id
"""
# A regra anterior (DATE, intervalo fechado), mantida só para mostrar o erro.
BUSCA_FECHADA_POR_DATA = """
SELECT e.event_id, COUNT(p.sk_produto) AS versoes
FROM eventos_fonte e
JOIN dim_produto p
  ON p.product_id = e.product_id
 AND DATE(e.ts) BETWEEN DATE(p.valido_de) AND DATE(p.valido_ate)
GROUP BY e.event_id ORDER BY e.event_id
"""


def test_scd2_mudanca_no_meio_do_dia_nao_conta_em_dobro(con: sqlite3.Connection) -> None:
    """O produto 1 muda de moda para casa às 14:30 de 10/03."""
    mudanca = "2024-03-10 14:30:00"
    con.executemany(
        "INSERT INTO dim_produto VALUES (?, 1, ?, 'marca', 't', 10.00, ?, ?, ?)",
        [(1, "moda", "2024-01-01 00:00:00", mudanca, 0),   # fechada no instante da mudança
         (2, "casa", mudanca, VALIDO_ATE, 1)],
    )
    con.execute("CREATE TEMP TABLE eventos_fonte (event_id TEXT, product_id INTEGER, ts TEXT)")
    con.executemany("INSERT INTO eventos_fonte VALUES (?, 1, ?)", [
        ("e1", "2024-03-10 09:00:00"),   # antes da mudança, no mesmo dia
        ("e2", mudanca),                 # no instante exato: já é a versão nova
        ("e3", "2024-03-10 16:00:00"),   # depois da mudança, no mesmo dia
        ("e4", "2024-02-01 12:00:00"),   # outro dia, só a versão antiga
    ])
    assert con.execute(BUSCA_VERSAO).fetchall() == [
        ("e1", 1, "moda"), ("e2", 1, "casa"), ("e3", 1, "casa"), ("e4", 1, "moda"),
    ]
    # Com DATE e intervalo fechado, os três eventos do dia da mudança casam
    # com as duas versões: a receita desse dia contaria em dobro.
    assert con.execute(BUSCA_FECHADA_POR_DATA).fetchall() == [
        ("e1", 2), ("e2", 2), ("e3", 2), ("e4", 1),
    ]


def test_scd2_recusa_intervalo_vazio(con: sqlite3.Connection) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        con.execute("INSERT INTO dim_produto VALUES (1, 1, 'moda', 'b', 't', 1.00, "
                    "'2024-03-10 14:30:00', '2024-03-10 14:30:00', 1)")
