"""Confere a execução local do job e imprime o relatório (evidência da Parte B).

Lê o diretório de dados da execução local (``aws-lab/data/reduzido``) e confere,
sem reaproveitar a lógica do job:

1. o invariante ``registros no raw = silver + quarentena``, sobre os arquivos
   gravados;
2. as métricas do job contra a sujeira injetada (manifesto do sujar_dados.py);
3. na entrada limpa, a gold igual à saída do estágio ``sql``;
4. na entrada suja, a gold igual a uma recomputação em pandas a partir da silver.

Termina com código 1 se alguma conferência falhar.
"""

from __future__ import annotations

import csv
import json
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq


def _metricas(lake: Path) -> dict[str, Any]:
    (arquivo,) = (lake / "_metricas").glob("part-*")
    return json.loads(arquivo.read_text(encoding="utf-8"))


def _receita_gold(lake: Path) -> dict[str, Decimal]:
    tabela = pq.read_table(lake / "gold" / "receita_por_categoria").to_pylist()
    return {linha["category"]: linha["revenue"] for linha in tabela}


def _arquivos(pasta: Path) -> tuple[int, float]:
    tamanhos = [p.stat().st_size for p in pasta.rglob("part-*.parquet")]
    return len(tamanhos), (sum(tamanhos) / len(tamanhos) / 1024 if tamanhos else 0.0)


def main(dados: Path) -> int:
    falhas: list[str] = []
    linhas: list[str] = []

    def conferir(condicao: bool, texto: str) -> None:
        linhas.append(f"- [{'OK' if condicao else 'FALHOU'}] {texto}")
        if not condicao:
            falhas.append(texto)

    lake, lake_limpo = dados / "lake", dados / "lake_limpo"
    m = _metricas(lake)
    esperado = json.loads((dados / "sujeira_esperada.json").read_text(encoding="utf-8"))

    linhas.append("## Contagens por camada (entrada suja)\n")
    linhas.append("| Base | Registros no raw | Silver | Quarentena | Linhas vazias |")
    linhas.append("|---|---:|---:|---:|---:|")
    for base in ("events", "products"):
        b = m[base]
        linhas.append(f"| {base} | {b['registros_raw']} | {b['silver']} | {b['quarentena']} "
                      f"| {b.get('linhas_vazias', '—')} |")
    linhas.append("\n## Quarentena por motivo (job × sujeira injetada)\n")
    linhas.append("| Base | Motivo | Job | Injetado |")
    linhas.append("|---|---|---:|---:|")
    for base in ("events", "products"):
        motivos = sorted(set(m[base]["por_motivo"]) | set(esperado[base]["por_motivo"]))
        for motivo in motivos:
            linhas.append(f"| {base} | `{motivo}` | {m[base]['por_motivo'].get(motivo, 0)} "
                          f"| {esperado[base]['por_motivo'].get(motivo, 0)} |")

    linhas.append("\n## Conferências\n")
    quarentena = pq.read_table(lake / "quarentena").to_pandas()
    for base in ("events", "products"):
        silver = pq.read_table(lake / "silver" / base).num_rows
        q = int((quarentena["base"] == base).sum())
        conferir(m[base]["registros_raw"] == silver + q,
                 f"{base}: {m[base]['registros_raw']} no raw = {silver} silver + {q} "
                 "quarentena (arquivos gravados)")
        for chave in ("registros_raw", "silver", "quarentena", "por_motivo"):
            conferir(m[base][chave] == esperado[base][chave],
                     f"{base}: `{chave}` do job igual ao da sujeira injetada")

    with (dados / "sql_limpo.csv").open(encoding="utf-8", newline="") as arquivo:
        sql = {linha["category"]: Decimal(linha["revenue"]) for linha in csv.DictReader(arquivo)}
    conferir(_receita_gold(lake_limpo) == sql,
             f"entrada limpa: gold `receita_por_categoria` igual ao estágio sql "
             f"({len(sql)} categorias)")

    eventos = pq.read_table(lake / "silver" / "events").to_pandas()
    produtos = pq.read_table(lake / "silver" / "products").to_pandas()
    compras = eventos[eventos["event_type"] == "purchase"].merge(
        produtos[["product_id", "category"]], on="product_id")
    recomputada = {categoria: sum(grupo["price"], Decimal("0.00"))
                   for categoria, grupo in compras.groupby("category")}
    conferir(_receita_gold(lake) == recomputada,
             "entrada suja: gold `receita_por_categoria` igual à recomputação em pandas "
             "a partir da silver")

    n, media = _arquivos(lake / "silver" / "events")
    particoes = sum(1 for p in (lake / "silver" / "events").iterdir() if p.is_dir())
    linhas.append(f"\nSilver de eventos: {particoes} partições `ano_mes`, {n} arquivos "
                  f"Parquet, {media:.1f} KiB por arquivo em média.")
    gold = pd.read_parquet(lake / "gold" / "receita_por_categoria")
    linhas.append("\n## Gold `receita_por_categoria` (entrada suja)\n")
    linhas.append("| category | revenue | compras |")
    linhas.append("|---|---:|---:|")
    for linha in gold.sort_values("category").itertuples():
        linhas.append(f"| {linha.category} | {linha.revenue} | {linha.compras} |")
    linhas.append(f"\nCompras de produto fora da silver de produtos (fora da gold): "
                  f"{m['gold']['compras_sem_produto']}.")

    print("\n".join(linhas))
    if falhas:
        print(f"\n{len(falhas)} conferência(s) falharam.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1])))
