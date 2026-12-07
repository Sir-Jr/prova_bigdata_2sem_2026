"""Gera os PNG de docs/visualizacao.md (passo 2 de 2).

Roda na imagem ``mercadofacil-graficos`` (``scripts/graficos/Dockerfile``) e
só lê ``scripts/graficos/dados_graficos.csv``, gerado pelo ``coletar.py``.

Reprodutibilidade:

- dependências fixadas (``requirements.txt``) e imagem base por digest;
- fonte fixada na DejaVu Sans **embutida no matplotlib** (``mpl-data``), e não
  nas fontes do sistema;
- PNG sem metadados de versão (``Software``), para dois PNG iguais terem o
  mesmo sha256.

Uso (na raiz do projeto)::

    docker build -t mercadofacil-graficos scripts/graficos
    docker run --rm --network none --user "$(id -u):$(id -g)" -v "$PWD:/app" -w /app \\
      mercadofacil-graficos python scripts/graficos/graficos.py
"""

from __future__ import annotations

import argparse
import csv
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt  # noqa: E402
from matplotlib import font_manager  # noqa: E402

RAIZ = Path(__file__).resolve().parents[2]
DADOS = Path(__file__).resolve().parent / "dados_graficos.csv"
SAIDA = RAIZ / "docs" / "img"
ARQUIVO_G1 = "g1_participacao_amostra_escala.png"
ARQUIVO_G2 = "g2_modelo_linha_de_base.png"

# Paleta categórica de referência (validada: CVD ΔE 26,6; o laranja tem
# contraste 2,88:1, por isso todo valor vem escrito na barra).
AZUL, LARANJA, CINZA = "#257de0", "#f47230", "#9c9c9c"
TEXTO, TEXTO_2, GRADE = "#191919", "#666666", "#e6e6e6"
DPI = 110


def configurar_fonte() -> str:
    """Usa a DejaVu Sans do próprio matplotlib e confere o arquivo escolhido."""
    caminho = Path(matplotlib.get_data_path()) / "fonts" / "ttf" / "DejaVuSans.ttf"
    font_manager.fontManager.addfont(str(caminho))
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 10,
        "axes.edgecolor": TEXTO_2, "axes.labelcolor": TEXTO,
        "xtick.color": TEXTO_2, "ytick.color": TEXTO_2,
        "axes.spines.top": False, "axes.spines.right": False,
    })
    escolhida = font_manager.findfont(font_manager.FontProperties(family="DejaVu Sans"))
    assert Path(escolhida).resolve() == caminho.resolve(), escolhida
    return escolhida


def ler_dados(caminho: Path) -> dict[tuple[str, str, str], dict[str, float]]:
    """``{(grafico, base, serie): {rotulo: valor}}``, na ordem do CSV."""
    dados: dict[tuple[str, str, str], dict[str, float]] = defaultdict(dict)
    with caminho.open(encoding="utf-8", newline="") as arquivo:
        for linha in csv.DictReader(arquivo):
            chave = (linha["grafico"], linha["base"], linha["serie"])
            dados[chave][linha["rotulo"]] = float(linha["valor"])
    return dados


def _salvar(figura: plt.Figure, destino: Path) -> None:
    figura.savefig(destino, dpi=DPI, metadata={"Software": None}, facecolor="white")
    plt.close(figura)


def grafico_participacao(dados: dict, destino: Path) -> None:
    """G1: a participação por categoria na amostra vale para a operação inteira?"""
    amostra = dados[("g1", "amostra", "pct_share")]
    escala = dados[("g1", "escala", "pct_share")]
    categorias = sorted(escala, key=lambda c: (-escala[c], c))  # ordem da escala
    altura = 0.36
    figura, eixo = plt.subplots(figsize=(8.2, 4.6))
    for i, categoria in enumerate(categorias):
        y = len(categorias) - 1 - i  # a maior em cima
        series = ((+altura / 2, amostra, AZUL), (-altura / 2, escala, LARANJA))
        for deslocamento, serie, cor in series:
            if categoria in serie:
                eixo.barh(y + deslocamento, serie[categoria], height=altura, color=cor,
                          edgecolor="white", linewidth=2)
                eixo.text(serie[categoria] + 0.6, y + deslocamento, f"{serie[categoria]:.2f}%",
                          va="center", fontsize=9, color=TEXTO)
            else:
                eixo.text(0.6, y + deslocamento, "sem compras na amostra", va="center",
                          fontsize=9, color=TEXTO_2, style="italic")
    eixo.axvline(20, color=TEXTO_2, linestyle="--", linewidth=1)
    eixo.text(20.4, -0.72, "partes iguais (5 categorias) = 20%", fontsize=8.5, color=TEXTO_2)
    eixo.set_ylim(-0.95, len(categorias) - 0.5)
    eixo.set_yticks(range(len(categorias)), list(reversed(categorias)))
    eixo.set_xlim(0, 60)
    eixo.set_xlabel("Participação na receita do Top-5 (pct_share, %)")
    eixo.xaxis.grid(True, color=GRADE, linewidth=0.8)
    eixo.set_axisbelow(True)
    eixo.legend(
        handles=[plt.Rectangle((0, 0), 1, 1, color=cor) for cor in (AZUL, LARANJA)],
        labels=["amostra (60 eventos, 6 compras)", "escala (5 M eventos, 500 mil compras)"],
        loc="upper right", frameon=False,
    )
    eixo.set_title("A participação por categoria na amostra vale para a operação inteira?",
                   loc="left", fontsize=11.5, color=TEXTO, pad=12)
    figura.text(0.01, 0.01, "Fonte: dashboard_dataset.csv (sql → dw → viz). "
                "Escala gerada por gerar_dados.py --modo escala --seed 42.",
                fontsize=8, color=TEXTO_2)
    figura.tight_layout(rect=(0, 0.04, 1, 1))
    _salvar(figura, destino)


def grafico_modelo(dados: dict, destino: Path) -> None:
    """G2: o modelo de conversão é melhor que prever 'ninguém converte'?"""
    bases = ["amostra", "escala"]
    rotulos = {"amostra": "amostra\n(teste: 18 linhas, 2 compras)",
               "escala": "escala\n(teste: 1,5 M linhas, 150 mil compras)"}
    largura = 0.34
    figura, eixo = plt.subplots(figsize=(7.4, 4.6))
    for deslocamento, serie, cor, nome in (
        (-largura / 2, "modelo", AZUL, "árvore de decisão (contrato)"),
        (+largura / 2, "linha_de_base", CINZA, "linha de base: sempre 'não converte'"),
    ):
        valores = [dados[("g2", base, serie)]["acuracia"] for base in bases]
        posicoes = [i + deslocamento for i in range(len(bases))]
        eixo.bar(posicoes, valores, width=largura, color=cor, edgecolor="white",
                 linewidth=2, label=nome)
        for x, v in zip(posicoes, valores):
            eixo.text(x, v + 0.015, f"{v:.4f}", ha="center", fontsize=9, color=TEXTO)
    eixo.set_xticks(range(len(bases)), [rotulos[b] for b in bases])
    eixo.set_ylim(0, 1.12)
    eixo.set_ylabel("Acurácia no conjunto de teste (0 a 1)")
    eixo.yaxis.grid(True, color=GRADE, linewidth=0.8)
    eixo.set_axisbelow(True)
    eixo.legend(loc="upper center", bbox_to_anchor=(0.5, -0.2), ncol=2, frameon=False)
    eixo.set_title("O modelo de conversão é melhor que prever 'ninguém converte'?",
                   loc="left", fontsize=11.5, color=TEXTO, pad=12)
    figura.text(0.01, 0.01, "Fonte: estágio ml (features price, price_ratio, user_bucket). "
                "Detalhes em docs/analise.md.", fontsize=8, color=TEXTO_2)
    figura.tight_layout(rect=(0, 0.04, 1, 1))
    _salvar(figura, destino)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dados", type=Path, default=DADOS)
    parser.add_argument("--saida", type=Path, default=SAIDA)
    args = parser.parse_args()
    fonte = configurar_fonte()
    dados = ler_dados(args.dados)
    args.saida.mkdir(parents=True, exist_ok=True)
    grafico_participacao(dados, args.saida / ARQUIVO_G1)
    grafico_modelo(dados, args.saida / ARQUIVO_G2)
    print(f"matplotlib {matplotlib.__version__}; fonte {Path(fonte).name}; "
          f"PNG em {args.saida}: {ARQUIVO_G1}, {ARQUIVO_G2}")


if __name__ == "__main__":
    main()
