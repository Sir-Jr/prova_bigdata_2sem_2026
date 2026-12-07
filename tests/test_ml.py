"""Testes do estágio ml: contrato do scikit-learn, dados sujos e vazamento."""

from __future__ import annotations

import json
import logging
import shutil
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

from mercadofacil import cli
from mercadofacil.estagios import ml

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"
FEATURES_PARQUET = AMOSTRA / "features.parquet"
FONTE = Path(ml.__file__)
COLUNAS_CONTRATO = ["price", "price_ratio", "user_bucket"]  # redigitado do README


def _oraculo(tabela: pd.DataFrame, colunas: list[str] = COLUNAS_CONTRATO) -> float:
    """O código do contrato, escrito à parte (não usa as funções do estágio)."""
    x_tr, x_te, y_tr, y_te = train_test_split(
        tabela[colunas], tabela["converteu"], test_size=0.3, random_state=42, shuffle=True
    )
    modelo = DecisionTreeClassifier(random_state=42).fit(x_tr, y_tr)
    return round(accuracy_score(y_te, modelo.predict(x_te)), 4)


def _rodar(origem: Path, destino: Path) -> tuple[int, Any]:
    codigo = cli.main(["ml", "--input", str(origem), "--output", str(destino)])
    dados = json.loads(destino.read_text(encoding="utf-8")) if destino.exists() else None
    return codigo, dados


def _gravar(tabela: pd.DataFrame, pasta: Path) -> Path:
    caminho = pasta / "features.parquet"
    tabela.to_parquet(caminho, index=False)
    return caminho


@pytest.fixture()
def amostra() -> pd.DataFrame:
    return pd.read_parquet(FEATURES_PARQUET)


# ------------------------------------------------------------------ contrato
@pytest.mark.parametrize("entrada", ["arquivo", "diretorio"])
def test_amostra_contra_oraculo(entrada: str, tmp_path: Path, amostra: pd.DataFrame) -> None:
    origem = FEATURES_PARQUET if entrada == "arquivo" else AMOSTRA
    codigo, dados = _rodar(origem, tmp_path / "ml_metrics.json")
    assert codigo == 0
    assert set(dados) == {"accuracy"}
    # Lido do arquivo: float (pega "0.94" em texto e 1 gravado como inteiro).
    assert type(dados["accuracy"]) is float
    assert dados["accuracy"] == _oraculo(amostra)


def test_configuracao_do_contrato_chega_ao_sklearn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    chamadas: dict[str, Any] = {}
    divisao_real = ml.train_test_split

    def espia_divisao(*args: Any, **kwargs: Any) -> Any:
        chamadas["colunas"] = list(args[0].columns)
        chamadas["kwargs"] = kwargs
        return divisao_real(*args, **kwargs)

    class ArvoreEspia(DecisionTreeClassifier):
        def __init__(self, **kwargs: Any) -> None:
            chamadas["arvore"] = kwargs
            super().__init__(**kwargs)

    monkeypatch.setattr(ml, "train_test_split", espia_divisao)
    monkeypatch.setattr(ml, "DecisionTreeClassifier", ArvoreEspia)
    assert _rodar(FEATURES_PARQUET, tmp_path / "m.json")[0] == 0

    assert chamadas["colunas"] == COLUNAS_CONTRATO
    assert chamadas["kwargs"] == {"test_size": 0.3, "random_state": 42, "shuffle": True}
    assert chamadas["arvore"] == {"random_state": 42}


def test_codigo_usa_o_sklearn_e_nao_usa_spark() -> None:
    codigo = FONTE.read_text(encoding="utf-8")
    for exigido in ("from sklearn.model_selection import train_test_split",
                    "from sklearn.tree import DecisionTreeClassifier"):
        assert exigido in codigo, exigido
    assert "pyspark" not in codigo and "sessao_spark" not in codigo


def test_ordem_das_linhas_e_preservada(tmp_path: Path, amostra: pd.DataFrame) -> None:
    # A ordem decide a divisão: o estágio não pode ordenar a entrada.
    invertida = amostra.iloc[::-1].reset_index(drop=True)
    _, dados = _rodar(_gravar(invertida, tmp_path), tmp_path / "m.json")
    assert dados["accuracy"] == _oraculo(invertida)
    assert _oraculo(invertida) != _oraculo(amostra), "o caso precisa distinguir as ordens"


def test_round_do_contrato_e_o_do_python() -> None:
    """O round(x, 4) do contrato age sobre um float do Python nesta versão.

    O ``round`` do Python arredonda o valor binário exato; o de um
    ``numpy.float64`` usa ``np.round`` (multiplica, arredonda e divide), e os
    dois divergem em frações como 1/160 = 0.00625. Se o ``accuracy_score``
    passasse a devolver ``numpy.float64``, o ``round(x, 4)`` literal mudaria
    de algoritmo; este teste avisa.
    """
    assert type(accuracy_score([0, 1, 1], [0, 1, 0])) is float
    assert round(1 / 160, 4) == 0.0063
    assert round(np.float64(1 / 160), 4) == 0.0062


# ------------------------------------------------------------------ entrada
def test_diretorio_de_part_files_falha(tmp_path: Path) -> None:
    pasta = tmp_path / "features.parquet"
    pasta.mkdir()
    shutil.copy(FEATURES_PARQUET, pasta / "part-00000.parquet")
    assert _rodar(pasta, tmp_path / "m.json") == (1, None)
    assert _rodar(tmp_path, tmp_path / "m.json") == (1, None)


def test_coluna_ausente_falha(
    tmp_path: Path, amostra: pd.DataFrame, caplog: pytest.LogCaptureFixture,
) -> None:
    origem = _gravar(amostra.drop(columns=["price_ratio"]), tmp_path)
    with caplog.at_level(logging.ERROR, logger="mercadofacil"):
        assert _rodar(origem, tmp_path / "m.json") == (1, None)
    assert "colunas ausentes em features.parquet: price_ratio" in caplog.text


# ------------------------------------------------------------------ dados sujos
def test_features_sujas_viram_nan_sem_mudar_as_linhas(
    tmp_path: Path, amostra: pd.DataFrame, caplog: pytest.LogCaptureFixture,
) -> None:
    suja = amostra.copy()
    suja["price_ratio"] = suja["price_ratio"].map(lambda v: f"{v}")  # texto numérico
    suja.loc[3, "price_ratio"] = "abc"
    suja.loc[5, "price_ratio"] = None
    suja.loc[7, "price"] = np.inf
    suja.loc[9, "price"] = np.nan

    # Esperado: o contrato sobre a mesma tabela, com os inválidos já em NaN.
    limpa = amostra.copy()
    limpa.loc[[3, 5], "price_ratio"] = np.nan
    limpa.loc[[7, 9], "price"] = np.nan

    with caplog.at_level(logging.WARNING, logger="mercadofacil.ml"):
        codigo, dados = _rodar(_gravar(suja, tmp_path), tmp_path / "m.json")
    assert codigo == 0
    assert dados["accuracy"] == _oraculo(limpa)
    for trecho in ("1 linhas com price nulo", "1 linhas com price inválido",
                   "1 linhas com price_ratio nulo", "1 linhas com price_ratio inválido"):
        assert trecho in caplog.text, trecho


def test_duplicatas_sao_mantidas(
    tmp_path: Path, amostra: pd.DataFrame, caplog: pytest.LogCaptureFixture,
) -> None:
    com_repetidas = pd.concat([amostra, amostra.iloc[:4]], ignore_index=True)
    with caplog.at_level(logging.WARNING, logger="mercadofacil.ml"):
        _, dados = _rodar(_gravar(com_repetidas, tmp_path), tmp_path / "m.json")
    assert dados["accuracy"] == _oraculo(com_repetidas)
    assert "4 linhas com event_id repetido: mantidas" in caplog.text


@pytest.mark.parametrize(
    ("valores", "mensagem"),
    [
        ({0: np.nan, 1: np.nan}, "2 linhas com converteu nulo"),
        ({0: 3}, "1 linhas com converteu fora de {0, 1}"),
        ({0: "sim"}, "1 linhas com converteu fora de {0, 1}"),
        ({0: True, 1: False}, "60 linhas com converteu fora de {0, 1}"),  # coluna bool
    ],
)
def test_rotulo_invalido_faz_o_estagio_falhar(
    valores: dict[int, Any], mensagem: str, tmp_path: Path, amostra: pd.DataFrame,
    caplog: pytest.LogCaptureFixture,
) -> None:
    suja = amostra.copy()
    if all(isinstance(v, bool) for v in valores.values()):
        suja["converteu"] = suja["converteu"].astype(bool)
    else:
        suja["converteu"] = suja["converteu"].astype(object)
        for linha, valor in valores.items():
            suja.loc[linha, "converteu"] = valor
        if any(isinstance(v, str) for v in valores.values()):
            suja["converteu"] = suja["converteu"].astype(str)
    with caplog.at_level(logging.ERROR, logger="mercadofacil"):
        assert _rodar(_gravar(suja, tmp_path), tmp_path / "m.json") == (1, None)
    assert mensagem in caplog.text


def test_rotulo_em_texto_ou_float_e_normalizado(tmp_path: Path, amostra: pd.DataFrame) -> None:
    for tipo in (str, float):
        suja = amostra.copy()
        suja["converteu"] = suja["converteu"].astype(tipo)
        _, dados = _rodar(_gravar(suja, tmp_path), tmp_path / "m.json")
        assert dados["accuracy"] == _oraculo(amostra), tipo


def test_poucas_linhas_falha_e_uma_classe_avisa(
    tmp_path: Path, amostra: pd.DataFrame, caplog: pytest.LogCaptureFixture,
) -> None:
    assert _rodar(_gravar(amostra.iloc[:1], tmp_path), tmp_path / "m.json") == (1, None)
    so_zeros = amostra[amostra["converteu"] == 0]
    with caplog.at_level(logging.WARNING, logger="mercadofacil.ml"):
        codigo, dados = _rodar(_gravar(so_zeros, tmp_path), tmp_path / "m.json")
    assert codigo == 0 and dados["accuracy"] == 1.0
    assert "uma única classe" in caplog.text


def test_log_traz_a_linha_de_base(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger="mercadofacil.ml"):
        _rodar(FEATURES_PARQUET, tmp_path / "m.json")
    assert "linha de base 'sempre 0'" in caplog.text


# ------------------------------------------------------------------ vazamento
def test_event_type_idx_vaza_o_rotulo(amostra: pd.DataFrame) -> None:
    """Evidência para o analise.md: event_type_idx = 2 se e só se converteu = 1."""
    tabela = pd.crosstab(amostra["event_type_idx"], amostra["converteu"])
    assert ((amostra["event_type_idx"] == 2) == (amostra["converteu"] == 1)).all()
    assert tabela.loc[2, 0] == 0 and tabela.loc[[0, 1], 1].sum() == 0

    contrato = _oraculo(amostra)
    assert _oraculo(amostra, COLUNAS_CONTRATO + ["event_type_idx"]) == 1.0
    assert _oraculo(amostra, ["event_type_idx"]) == 1.0
    assert contrato < 1.0, "sem a coluna, o modelo não acerta tudo"
    assert "event_type_idx" not in ml.FEATURES
