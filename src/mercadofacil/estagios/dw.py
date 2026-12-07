"""Estágio ``dw``: Top-5 categorias por receita, com ranking em SQL.

Contrato (README, "Data Warehouse"):

- entrada: ``revenue_by_category.csv`` (saída do ``sql``); saída:
  ``top_categories.csv`` com cabeçalho ``category,revenue,rank``;
- as 5 categorias de maior receita (ou todas, se houver menos de 5);
- ``rank`` começa em 1 para a maior receita. Empate de receita: ``category``
  crescente; ordenação por ``rank`` crescente; ``revenue`` com 2 casas.

Leitura do contrato: o desempate por ``category`` dá ranks **distintos**
(1, 2, 3), e não compartilhados (1, 1, 3). O trecho "Empate de receita:
``category`` crescente" vem logo depois da definição do ``rank``, e o corte
das "5 categorias" fica sempre em 5 linhas. É o ``ROW_NUMBER()``.

Fluxo, com os papéis de um warehouse::

    revenue_by_category.csv ─ carga (Python) ─► (category, centavos, revenue)
        validada e tipada: a regra do valor exibido, uma só
    Spark SQL: ROW_NUMBER() OVER (ORDER BY centavos DESC, category ASC)
        ─ rank <= 5 ─► top_categories.csv

O empate é decidido pelo **valor exibido** (2 casas, em centavos), calculado
uma vez no Python com ``formatar_2casas``. O SQL ordena uma chave inteira
pronta e não arredonda nada: o ``ROUND`` e o ``CAST AS DECIMAL`` do Spark são
half-up, e o ``f"{x:.2f}"`` do contrato arredonda o valor binário. Exemplo:
``"10.305"`` sai ``10.30`` e empata com ``"10.30"``.
"""

from __future__ import annotations

import csv
import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

from mercadofacil.normalizacao import ValorInvalido, normalizar_preco
from mercadofacil.saida import escrever_csv, formatar_2casas
from mercadofacil.spark import sessao_spark

NOME_ARQUIVO = "revenue_by_category.csv"
CABECALHO_ENTRADA = ["category", "revenue"]
CABECALHO = ("category", "revenue", "rank")
LIMITE = 5
CODIFICACAO = "utf-8-sig"  # um BOM colaria no nome da coluna category

# O ranking do contrato, em SQL. A view "receitas" já chega validada, com a
# chave de ordenação em centavos (BIGINT) e o texto exibido pronto.
# ORDER BY de texto no Spark compara bytes UTF-8 = ordem do sorted() do Python.
CONSULTA_TOP_CATEGORIAS = f"""
SELECT category, revenue, rank
FROM (
    SELECT category, revenue,
           ROW_NUMBER() OVER (ORDER BY centavos DESC, category ASC) AS rank
    FROM receitas
)
WHERE rank <= {LIMITE}
ORDER BY rank
"""

log = logging.getLogger("mercadofacil.dw")


class EntradaInvalida(ValueError):
    """O arquivo não tem o cabeçalho de ``revenue_by_category.csv``."""


@dataclass(frozen=True)
class Receita:
    """Uma categoria pronta para o ranking."""

    category: str
    revenue: str      # texto exibido, 2 casas
    centavos: int     # chave de ordenação, do mesmo texto


@dataclass
class Contadores:
    linhas_malformadas: int = 0
    sem_categoria: int = 0
    receita_invalida: int = 0
    repetidas: dict[str, int] = field(default_factory=dict)


# ------------------------------------------------------------------ carga
def para_centavos(texto_2casas: str) -> int:
    """``"10.30"`` → ``1030``; ``"-0.50"`` → ``-50`` (exato, via Decimal)."""
    return int(Decimal(texto_2casas) * 100)


def carregar(linhas: Iterable[list[str]], contadores: Contadores | None = None) -> list[Receita]:
    """Valida o CSV de receitas e devolve uma linha por categoria.

    - cabeçalho diferente de ``category,revenue``: :class:`EntradaInvalida`;
    - linha com outro número de colunas: descartada, com contagem;
    - ``category`` vazia: fora (campo de agrupamento vazio);
    - ``revenue`` vazio ou inválido (regra do preço em texto): fora do
      ranking, porque sem valor não há posição;
    - categoria repetida: as receitas são **somadas**. A receita é uma medida
      aditiva, e duas linhas da mesma categoria são lidas como somas parciais.
    """
    contadores = contadores if contadores is not None else Contadores()
    iterador = iter(linhas)
    cabecalho = next(iterador, None)
    if cabecalho != CABECALHO_ENTRADA:
        raise EntradaInvalida(
            f"cabeçalho {cabecalho!r}; o esperado é {','.join(CABECALHO_ENTRADA)}"
        )
    somas: dict[str, float] = {}
    for linha in iterador:
        if not linha:
            continue  # linha em branco
        if len(linha) != len(CABECALHO_ENTRADA):
            contadores.linhas_malformadas += 1
            continue
        categoria, texto = linha
        if not categoria.strip():
            contadores.sem_categoria += 1
            continue
        try:
            valor = normalizar_preco(texto, "revenue")
        except ValorInvalido:
            valor = None
        if valor is None:
            contadores.receita_invalida += 1
            continue
        if categoria in somas:
            contadores.repetidas[categoria] = contadores.repetidas.get(categoria, 1) + 1
            somas[categoria] += valor
        else:
            somas[categoria] = valor

    receitas = []
    for categoria, soma in somas.items():
        texto = formatar_2casas(soma)
        if texto == "-0.00":  # soma negativa minúscula: o valor exibido é zero
            texto = "0.00"
        receitas.append(Receita(categoria, texto, para_centavos(texto)))
    return receitas


# ------------------------------------------------------------------ SQL
def ranquear(receitas: list[Receita]) -> list[tuple[str, str, int]]:
    """Executa o ranking em Spark SQL e devolve ``[(category, revenue, rank)]``."""
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    esquema = StructType([
        StructField("category", StringType(), nullable=False),
        StructField("revenue", StringType(), nullable=False),
        StructField("centavos", LongType(), nullable=False),
    ])
    with sessao_spark("dw") as spark:
        dados = [(r.category, r.revenue, r.centavos) for r in receitas]
        spark.createDataFrame(dados, esquema).createOrReplaceTempView("receitas")
        linhas = spark.sql(CONSULTA_TOP_CATEGORIAS).collect()  # no máximo 5 linhas
    return [(linha["category"], linha["revenue"], int(linha["rank"])) for linha in linhas]


# ------------------------------------------------------------------ estágio
def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``revenue_by_category.csv`` ou o diretório que o contém."""
    if entrada.is_dir():
        arquivo = entrada / NOME_ARQUIVO
        if not arquivo.is_file():
            raise FileNotFoundError(f"{NOME_ARQUIVO} não encontrado em {entrada}")
        return arquivo
    return entrada


def _avisar(c: Contadores, receitas: list[Receita]) -> None:
    if c.linhas_malformadas:
        log.warning("%d linhas com número de colunas diferente de 2 descartadas",
                    c.linhas_malformadas)
    if c.sem_categoria:
        log.warning("%d linhas com category vazia ficam fora do ranking", c.sem_categoria)
    if c.receita_invalida:
        log.warning("%d linhas com revenue vazio ou inválido ficam fora do ranking",
                    c.receita_invalida)
    for categoria, vezes in c.repetidas.items():
        log.warning("categoria %r aparece %d vezes: receitas somadas (somas parciais)",
                    categoria, vezes)
    negativas = sum(1 for r in receitas if r.centavos < 0)
    if negativas:
        log.warning("%d categorias com receita negativa entram no ranking como estão",
                    negativas)


def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)
    contadores = Contadores()
    with arquivo.open(encoding=CODIFICACAO, newline="") as fonte:
        receitas = carregar(csv.reader(fonte), contadores)
    _avisar(contadores, receitas)

    top = ranquear(receitas) if receitas else []
    log.info("%d categorias válidas; top %d gravadas", len(receitas), len(top))
    escrever_csv(saida, CABECALHO, top)
