"""Estágio ``viz``: participação de cada categoria no Top-5 (dataset do painel).

Contrato (README, "Visualização"):

- entrada: ``top_categories.csv`` (saída do ``dw``); saída:
  ``dashboard_dataset.csv`` com cabeçalho ``category,revenue,rank,pct_share``;
- ``pct_share = revenue / soma das revenue do arquivo de entrada × 100``, com
  2 casas decimais; ordenação por ``rank`` crescente.

Leitura do contrato: a soma é a das linhas do ``top_categories.csv``, então o
``pct_share`` é a participação **dentro do Top-5**, e não no total de
receitas. Com os dados do gerador, que tem exatamente 5 categorias, as duas
coincidem. Cada porcentagem é arredondada sozinha, como a fórmula manda: a
soma pode dar 99,99 ou 100,01 (três receitas iguais dão 33,33 × 3), e o
estágio não força 100.

Sem Spark: a conta é linha a linha sobre no máximo 5 linhas. A competência do
tema está nos gráficos (``docs/visualizacao.md``).
"""

from __future__ import annotations

import csv
import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

from mercadofacil.normalizacao import ValorInvalido, normalizar_inteiro, normalizar_preco
from mercadofacil.saida import escrever_csv, formatar_2casas

NOME_ARQUIVO = "top_categories.csv"
CABECALHO_ENTRADA = ["category", "revenue", "rank"]
CABECALHO = ("category", "revenue", "rank", "pct_share")
CODIFICACAO = "utf-8-sig"
SEM_PARTICIPACAO = "0.00"

log = logging.getLogger("mercadofacil.viz")


class EntradaInvalida(ValueError):
    """O arquivo não tem o cabeçalho de ``top_categories.csv``."""


@dataclass(frozen=True)
class Posicao:
    category: str
    revenue: float
    rank: int


@dataclass
class Contadores:
    linhas_malformadas: int = 0
    sem_categoria: int = 0
    receita_invalida: int = 0
    rank_invalido: int = 0
    repetidas: int = 0


def carregar(linhas: Iterable[list[str]], contadores: Contadores | None = None) -> list[Posicao]:
    """Valida o Top-5 com as regras do ``dw``, exceto a de categoria repetida.

    Aqui cada linha é uma **posição** do ranking, e não uma soma parcial:
    somar contaria a receita duas vezes. De uma categoria repetida fica a
    **melhor posição** (menor ``rank``; no empate, a primeira do arquivo),
    com aviso, qualquer que seja a ordem das linhas no arquivo.
    """
    contadores = contadores if contadores is not None else Contadores()
    iterador = iter(linhas)
    cabecalho = next(iterador, None)
    if cabecalho != CABECALHO_ENTRADA:
        raise EntradaInvalida(
            f"cabeçalho {cabecalho!r}; o esperado é {','.join(CABECALHO_ENTRADA)}"
        )
    validas: list[Posicao] = []
    for linha in iterador:
        if not linha:
            continue
        if len(linha) != len(CABECALHO_ENTRADA):
            contadores.linhas_malformadas += 1
            continue
        categoria, texto_receita, texto_rank = linha
        if not categoria.strip():
            contadores.sem_categoria += 1
            continue
        try:
            receita = normalizar_preco(texto_receita, "revenue")
        except ValorInvalido:
            receita = None
        if receita is None:
            contadores.receita_invalida += 1
            continue
        try:
            rank = normalizar_inteiro(texto_rank, "rank")
        except ValorInvalido:
            contadores.rank_invalido += 1
            continue
        validas.append(Posicao(categoria, receita, rank))
    # Ordena antes de deduplicar: a sobrevivente é a de melhor posição, e não
    # a que aparece antes no arquivo. O sort é estável (empate: ordem do arquivo).
    validas.sort(key=lambda p: (p.rank, p.category))
    vistas: set[str] = set()
    posicoes: list[Posicao] = []
    for posicao in validas:
        if posicao.category in vistas:
            contadores.repetidas += 1
            continue
        vistas.add(posicao.category)
        posicoes.append(posicao)
    return posicoes


def participacoes(posicoes: list[Posicao]) -> list[tuple[str, str, int, str]]:
    """Aplica a fórmula do contrato. Com soma ≤ 0, a participação não existe."""
    total = sum(p.revenue for p in posicoes)
    if total <= 0:
        if posicoes:
            log.warning(
                "soma das receitas = %s: participação indefinida, pct_share = %s "
                "em todas as linhas", formatar_2casas(total), SEM_PARTICIPACAO,
            )
        return [(p.category, formatar_2casas(p.revenue), p.rank, SEM_PARTICIPACAO)
                for p in posicoes]
    if any(p.revenue < 0 for p in posicoes):
        log.warning("há receita negativa: algum pct_share fica negativo ou acima de 100")
    return [
        (p.category, formatar_2casas(p.revenue), p.rank,
         formatar_2casas(p.revenue / total * 100))
        for p in posicoes
    ]


def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``top_categories.csv`` ou o diretório que o contém."""
    if entrada.is_dir():
        arquivo = entrada / NOME_ARQUIVO
        if not arquivo.is_file():
            raise FileNotFoundError(f"{NOME_ARQUIVO} não encontrado em {entrada}")
        return arquivo
    return entrada


def _avisar(c: Contadores) -> None:
    for quantidade, motivo in (
        (c.linhas_malformadas, "com número de colunas diferente de 3 descartadas"),
        (c.sem_categoria, "com category vazia ficam fora"),
        (c.receita_invalida, "com revenue vazio ou inválido ficam fora"),
        (c.rank_invalido, "com rank inválido ficam fora"),
        (c.repetidas, "com category repetida: fica a de menor rank"),
    ):
        if quantidade:
            log.warning("%d linhas %s", quantidade, motivo)


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)
    contadores = Contadores()
    with arquivo.open(encoding=CODIFICACAO, newline="") as fonte:
        posicoes = carregar(csv.reader(fonte), contadores)
    _avisar(contadores)
    linhas = participacoes(posicoes)
    soma = sum(float(linha[3]) for linha in linhas)
    log.info("%d categorias; soma dos pct_share arredondados = %.2f", len(linhas), soma)
    escrever_csv(saida, CABECALHO, linhas)
