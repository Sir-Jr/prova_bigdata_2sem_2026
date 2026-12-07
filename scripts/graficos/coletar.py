"""Coleta os números dos gráficos de docs/visualizacao.md (passo 1 de 2).

Roda na **imagem da prova** (tem Spark, scikit-learn e o pacote
``mercadofacil``) e grava ``scripts/graficos/dados_graficos.csv``, um CSV
pequeno e versionado. O passo 2 (``graficos.py``) só lê esse CSV, então os
PNG podem ser regerados sem os dados em escala.

Para cada base (amostra e escala):

- G1: executa ``sql → dw → viz`` pela CLI e lê o ``pct_share`` do
  ``dashboard_dataset.csv``;
- G2: executa a divisão e a árvore do estágio ``ml`` e lê a acurácia e a
  linha de base "sempre a classe majoritária" no mesmo conjunto de teste.

Uso (na raiz do projeto). Roda como root porque o Spark não sobe com um UID
sem entrada no /etc/passwd (o Ivy recusa o diretório home ``?``); o
``chown`` devolve o CSV ao seu usuário::

    docker run --rm --network none -e PYTHONPATH=src -e DONO="$(id -u):$(id -g)" \\
      -v "$PWD:/app" -w /app -v "$PWD/aws-lab/data/escala:/escala:ro" mercadofacil \\
      bash -c 'python scripts/graficos/coletar.py --amostra data/amostra --escala /escala \\
               && chown "$DONO" scripts/graficos/dados_graficos.csv'
"""

from __future__ import annotations

import argparse
import csv
import tempfile
from pathlib import Path

from mercadofacil import cli
from mercadofacil.estagios import ml
from mercadofacil.saida import escrever_csv

SAIDA_PADRAO = Path(__file__).resolve().parent / "dados_graficos.csv"
CABECALHO = ("grafico", "base", "serie", "rotulo", "valor")


def participacoes(base: Path) -> list[tuple[str, str]]:
    """``[(category, pct_share)]`` do ``dashboard_dataset.csv``, via ``sql → dw → viz``."""
    with tempfile.TemporaryDirectory() as pasta:
        saida = Path(pasta)
        for estagio, entrada, arquivo in (
            ("sql", base, "revenue_by_category.csv"),
            ("dw", saida, "top_categories.csv"),
            ("viz", saida, "dashboard_dataset.csv"),
        ):
            codigo = cli.main([estagio, "--input", str(entrada), "--output", str(saida / arquivo)])
            if codigo != 0:
                raise RuntimeError(f"o estágio {estagio} terminou com código {codigo}")
        with (saida / "dashboard_dataset.csv").open(encoding="utf-8", newline="") as arquivo:
            return [(linha["category"], linha["pct_share"]) for linha in csv.DictReader(arquivo)]


def acuracias(base: Path) -> tuple[float, float]:
    """Acurácia do modelo do contrato e da linha de base, no mesmo teste."""
    tabela = ml.ler_features(ml.localizar_entrada(base))
    resultado = ml.treinar_e_avaliar(
        ml.preparar_features(tabela), ml.preparar_rotulo(tabela[ml.ROTULO])
    )
    return resultado.acuracia, round(resultado.acertos_base / resultado.teste, 4)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--amostra", type=Path, required=True)
    parser.add_argument("--escala", type=Path, required=True)
    parser.add_argument("--saida", type=Path, default=SAIDA_PADRAO)
    args = parser.parse_args()

    linhas: list[tuple[str, str, str, str, str]] = []
    for nome, base in (("amostra", args.amostra), ("escala", args.escala)):
        for categoria, pct in participacoes(base):
            linhas.append(("g1", nome, "pct_share", categoria, pct))
        modelo, linha_de_base = acuracias(base)
        linhas.append(("g2", nome, "modelo", "acuracia", f"{modelo:.4f}"))
        linhas.append(("g2", nome, "linha_de_base", "acuracia", f"{linha_de_base:.4f}"))
    escrever_csv(args.saida, CABECALHO, linhas)
    print(f"{len(linhas)} linhas em {args.saida}")


if __name__ == "__main__":
    main()
