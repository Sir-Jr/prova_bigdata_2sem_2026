"""Compara a execução do job no Glue com a execução local, sobre o mesmo raw.

O reduzido sujo (aws-lab/data/reduzido/raw) roda nos dois lugares com o mesmo
script. As saídas têm de ser iguais: métricas, gold (linha a linha) e o
conteúdo da silver e da quarentena (contagens por base e por motivo, e o
conjunto de event_id / product_id).

    aws s3 sync s3://<bucket>/ aws-lab/data/nuvem_reduzido/ \\
        --exclude "*" --include "silver/*" --include "quarentena/*" \\
        --include "gold/*" --include "_metricas/*"
    docker run --rm --network none -v "$PWD:/app" -w /app mercadofacil \\
        python aws-lab/scripts/comparar_nuvem_local.py \\
        aws-lab/data/reduzido/lake aws-lab/data/nuvem_reduzido

Termina com código 1 se houver diferença.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq


def _metricas(lake: Path) -> dict[str, Any]:
    (arquivo,) = (lake / "_metricas").glob("part-*")
    return json.loads(arquivo.read_text(encoding="utf-8"))


def _linhas(pasta: Path, ordem: list[str]) -> list[tuple[Any, ...]]:
    tabela = pq.read_table(pasta).to_pylist()
    return sorted(tuple(str(linha[c]) for c in ordem) for linha in tabela)


def _ids(pasta: Path, coluna: str) -> set[str]:
    return {str(v) for v in pq.read_table(pasta, columns=[coluna]).column(coluna).to_pylist()}


def _quarentena(lake: Path) -> list[tuple[str, str, str]]:
    tabela = pq.read_table(lake / "quarentena").to_pylist()
    return sorted((str(l["base"]), l["motivo"], l["linha_original"]) for l in tabela)


def main(local: Path, nuvem: Path) -> int:
    falhas: list[str] = []

    def conferir(condicao: bool, texto: str) -> None:
        print(f"- [{'OK' if condicao else 'DIFERENTE'}] {texto}")
        if not condicao:
            falhas.append(texto)

    m_local, m_nuvem = _metricas(local), _metricas(nuvem)
    conferir(m_local == m_nuvem, "_metricas iguais (contagens por camada e por motivo)")
    if m_local != m_nuvem:
        print(json.dumps({"local": m_local, "nuvem": m_nuvem}, indent=1, sort_keys=True))
    conferir(_linhas(local / "gold" / "receita_por_categoria", ["category", "revenue", "compras"])
             == _linhas(nuvem / "gold" / "receita_por_categoria",
                        ["category", "revenue", "compras"]),
             "gold receita_por_categoria igual, linha a linha")
    colunas = ["ano_mes", "category", "revenue", "compras", "ticket_medio"]
    conferir(_linhas(local / "gold" / "receita_mensal_por_categoria", colunas)
             == _linhas(nuvem / "gold" / "receita_mensal_por_categoria", colunas),
             "gold receita_mensal_por_categoria igual, linha a linha")
    conferir(_ids(local / "silver" / "events", "event_id")
             == _ids(nuvem / "silver" / "events", "event_id"),
             "silver events: mesmo conjunto de event_id")
    conferir(_ids(local / "silver" / "products", "product_id")
             == _ids(nuvem / "silver" / "products", "product_id"),
             "silver products: mesmo conjunto de product_id")
    conferir(_quarentena(local) == _quarentena(nuvem),
             "quarentena igual (base, motivo e linha original de cada registro)")
    tipos = {campo.name: str(campo.type)
             for campo in pq.read_schema(next((nuvem / "gold" / "receita_por_categoria")
                                              .glob("*.parquet")))}
    conferir(tipos.get("revenue") == "decimal128(22, 2)",
             f"gold na nuvem com revenue decimal(22,2) (lido: {tipos.get('revenue')})")
    if falhas:
        print(f"\n{len(falhas)} diferença(s).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1]), Path(sys.argv[2])))
