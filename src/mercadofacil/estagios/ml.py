"""Estágio ``ml``: árvore de decisão (scikit-learn) e acurácia no teste.

Contrato (README, "Machine Learning"):

- entrada: ``features.parquet``; saída: ``ml_metrics.json`` no formato
  ``{"accuracy": <float>}``;
- features, nesta ordem: ``price``, ``price_ratio``, ``user_bucket``;
  rótulo: ``converteu``;
- divisão: ``train_test_split(X, y, test_size=0.3, random_state=42, shuffle=True)``;
- modelo: ``DecisionTreeClassifier(random_state=42)``;
- métrica: acurácia no conjunto de teste, arredondada com ``round(x, 4)``.

Fluxo::

    features.parquet ─ pandas ─► X (3 features, ordem fixa), y (converteu)
        ─ train_test_split (70/30) ─► DecisionTreeClassifier.fit(treino)
        ─ accuracy_score(teste) ─ round(4) ─► ml_metrics.json

Critério dos dados sujos: **nenhuma regra muda quais linhas entram no
``train_test_split``**. Descartar ou deduplicar linhas muda a divisão e deixa
a acurácia incomparável sem aviso. Por isso:

- feature nula fica NaN (a árvore do scikit-learn 1.4.2 aceita NaN);
- feature infinita ou texto não numérico vira NaN (corrige o valor, não a linha);
- linha duplicada é mantida, com aviso;
- rótulo nulo ou fora de {0, 1} não tem correção sem mexer em linha: o estágio
  falha (código 1) com a contagem.

Sem Spark: o contrato fixa o scikit-learn, que treina num processo só, com os
dados em memória. Subir a JVM só para ler o Parquet não paralelizaria o treino.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from pandas.api.types import is_bool_dtype, is_integer_dtype, is_numeric_dtype
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

from mercadofacil.normalizacao import ValorInvalido, normalizar_inteiro, normalizar_preco
from mercadofacil.saida import escrever_json

NOME_ARQUIVO = "features.parquet"

# Configuração do contrato. A ordem das features importa: o random_state da
# árvore desempata features com o mesmo ganho pela posição de cada uma.
FEATURES: tuple[str, ...] = ("price", "price_ratio", "user_bucket")
ROTULO = "converteu"
CHAVE = "event_id"  # só para o aviso de duplicatas; não entra no modelo
TAMANHO_TESTE = 0.3
SEMENTE = 42
CASAS_ACURACIA = 4
CLASSES_ROTULO = frozenset({0, 1})
MINIMO_LINHAS = 2  # com menos, o train_test_split não forma treino e teste

log = logging.getLogger("mercadofacil.ml")


class EntradaInvalida(ValueError):
    """A entrada não é um ``features.parquet`` utilizável pelo contrato."""


@dataclass(frozen=True)
class Resultado:
    """Acurácia e números de apoio para o log e para o ``analise.md``."""

    acuracia: float
    linhas: int
    treino: int
    teste: int
    positivos_teste: int
    acertos_modelo: int
    acertos_base: int
    classe_base: int


# ------------------------------------------------------------------ leitura
def localizar_entrada(entrada: Path) -> Path:
    """Aceita o próprio ``features.parquet`` ou o diretório que o contém.

    Um ``features.parquet`` que é diretório (``part-*`` do Spark) é recusado:
    a ordem das linhas decide a divisão, e a ordem de leitura de vários
    arquivos não foi verificada como garantida.
    """
    if entrada.is_dir() and (entrada / NOME_ARQUIVO).exists():
        entrada = entrada / NOME_ARQUIVO
    if entrada.is_dir():
        raise EntradaInvalida(
            f"{entrada} é um diretório: o estágio espera o arquivo {NOME_ARQUIVO} "
            "(um diretório de part-* não tem ordem de linhas garantida, e a "
            "ordem decide a divisão treino/teste)"
        )
    return entrada


def ler_features(arquivo: Path) -> pd.DataFrame:
    """Lê só as colunas usadas, na ordem física do arquivo (sem reordenar)."""
    nomes = pq.read_schema(arquivo).names
    faltando = [c for c in (*FEATURES, ROTULO) if c not in nomes]
    if faltando:
        raise EntradaInvalida(f"colunas ausentes em {arquivo.name}: {', '.join(faltando)}")
    colunas = [*FEATURES, ROTULO] + ([CHAVE] if CHAVE in nomes else [])
    return pd.read_parquet(arquivo, columns=colunas)


# ------------------------------------------------------------------ preparação
def _numero_ou_nan(valor: Any, campo: str) -> float:
    """Regra do preço em texto (``normalizacao``) aplicada a uma feature."""
    try:
        numero = normalizar_preco(valor, campo)
    except ValorInvalido:
        return math.nan
    return math.nan if numero is None else numero


def preparar_feature(serie: pd.Series) -> tuple[pd.Series, int, int]:
    """Converte uma feature para float sem mudar o número de linhas.

    Devolve a coluna, a quantidade de nulos de origem e a de valores
    inválidos que viraram NaN (infinito, texto não numérico, booleano).
    """
    nulos = int(serie.isna().sum())
    if is_numeric_dtype(serie) and not is_bool_dtype(serie):
        numeros = serie.astype("float64")
    else:
        numeros = serie.map(
            lambda v: math.nan if pd.isna(v) else _numero_ou_nan(v, str(serie.name))
        ).astype("float64")
    infinitos = np.isinf(numeros.to_numpy())
    numeros = numeros.mask(infinitos)
    anulados = int(numeros.isna().sum()) - nulos
    return numeros, nulos, anulados


def preparar_features(tabela: pd.DataFrame) -> pd.DataFrame:
    """Monta X com as features do contrato, na ordem do contrato."""
    colunas = {}
    for nome in FEATURES:
        colunas[nome], nulos, anulados = preparar_feature(tabela[nome])
        if nulos:
            log.warning("%d linhas com %s nulo: ficam NaN (a árvore aceita NaN)", nulos, nome)
        if anulados:
            log.warning(
                "%d linhas com %s inválido (infinito, texto ou booleano): "
                "o valor vira NaN e a linha continua", anulados, nome,
            )
    return pd.DataFrame(colunas, index=tabela.index)[list(FEATURES)]


def _inteiro_ou_none(valor: Any) -> int | None:
    try:
        return normalizar_inteiro(valor, ROTULO)
    except ValorInvalido:
        return None


def preparar_rotulo(serie: pd.Series) -> pd.Series:
    """Valida o rótulo: 0 ou 1. Qualquer outro caso faz o estágio falhar.

    ``"1"`` e ``1.0`` viram ``1`` (só muda o valor, não a linha). Nulo, valor
    fora de {0, 1} ou não inteiro não têm correção sem descartar a linha, o
    que mudaria a divisão: levanta :class:`EntradaInvalida` com a contagem.
    """
    nulos = int(serie.isna().sum())
    if nulos:
        raise EntradaInvalida(
            f"{nulos} linhas com {ROTULO} nulo: sem rótulo não há como treinar "
            "nem avaliar, e descartá-las mudaria a divisão treino/teste"
        )
    if is_integer_dtype(serie) and not is_bool_dtype(serie):
        valores = serie.astype("int64")
        invalidos = ~valores.isin(CLASSES_ROTULO)
    else:
        convertidos = serie.map(_inteiro_ou_none)
        invalidos = convertidos.isna() | ~convertidos.isin(CLASSES_ROTULO)
        valores = convertidos.where(~invalidos, -1).astype("int64")
    if invalidos.any():
        exemplos = ", ".join(repr(v) for v in serie[invalidos].unique()[:3])
        raise EntradaInvalida(
            f"{int(invalidos.sum())} linhas com {ROTULO} fora de {{0, 1}} "
            f"(ex.: {exemplos}): o rótulo é binário, e descartá-las mudaria a divisão"
        )
    return valores


def avisar_duplicatas(tabela: pd.DataFrame) -> None:
    """Duplicatas ficam (deduplicar mudaria a divisão); só o log avisa."""
    if CHAVE not in tabela.columns:
        return
    repetidas = int(tabela[CHAVE].duplicated().sum())
    if repetidas:
        log.warning(
            "%d linhas com %s repetido: mantidas (deduplicar mudaria a divisão "
            "treino/teste)", repetidas, CHAVE,
        )


# ------------------------------------------------------------------ modelo
def treinar_e_avaliar(x: pd.DataFrame, y: pd.Series) -> Resultado:
    """Divisão, treino e acurácia exatamente como o contrato descreve."""
    if len(y) < MINIMO_LINHAS:
        raise EntradaInvalida(
            f"{len(y)} linhas: são necessárias ao menos {MINIMO_LINHAS} para "
            "separar treino e teste"
        )
    if y.nunique() < 2:
        log.warning(
            "o rótulo tem uma única classe (%s): a acurácia não mede capacidade "
            "de prever", y.iloc[0],
        )
    x_treino, x_teste, y_treino, y_teste = train_test_split(
        x, y, test_size=TAMANHO_TESTE, random_state=SEMENTE, shuffle=True
    )
    modelo = DecisionTreeClassifier(random_state=SEMENTE)
    modelo.fit(x_treino, y_treino)
    previsto = modelo.predict(x_teste)
    # round(x, 4) literal do contrato. No scikit-learn 1.4.2 o accuracy_score
    # devolve float do Python, então é o round do Python (teste
    # test_round_do_contrato_e_o_do_python). O float() só garante o tipo no JSON.
    acuracia = float(round(accuracy_score(y_teste, previsto), CASAS_ACURACIA))

    # Linha de base: sempre a classe mais frequente no treino. Só para o log.
    classe_base = int(y_treino.mode().min())
    return Resultado(
        acuracia=acuracia,
        linhas=len(y),
        treino=len(y_treino),
        teste=len(y_teste),
        positivos_teste=int((y_teste == 1).sum()),
        acertos_modelo=int((previsto == y_teste.to_numpy()).sum()),
        acertos_base=int((y_teste == classe_base).sum()),
        classe_base=classe_base,
    )


# ------------------------------------------------------------------ estágio
def executar(entrada: Path, saida: Path) -> None:
    """Ponto de entrada do estágio (chamado pela CLI)."""
    arquivo = localizar_entrada(entrada)
    tabela = ler_features(arquivo)
    avisar_duplicatas(tabela)
    y = preparar_rotulo(tabela[ROTULO])
    x = preparar_features(tabela)

    r = treinar_e_avaliar(x, y)
    log.info(
        "%d linhas: treino %d, teste %d (%d positivos no teste)",
        r.linhas, r.treino, r.teste, r.positivos_teste,
    )
    log.info(
        "acurácia %.4f (%d/%d acertos); linha de base 'sempre %d': %d/%d acertos",
        r.acuracia, r.acertos_modelo, r.teste, r.classe_base, r.acertos_base, r.teste,
    )
    escrever_json(saida, {"accuracy": r.acuracia})
