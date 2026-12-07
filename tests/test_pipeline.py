"""Testes do estágio pipeline com estágios falsos (rápidos, sem Spark).

Os falsos substituem ``estagios.carregar``: registram quem foi chamado e com
qual entrada, e gravam saídas prontas. Assim se verifica a ordem, o
encadeamento sql → dw, a derivação das 7 chaves e o comportamento na falha,
sem rodar os estágios de verdade (isso fica em test_pipeline_ponta_a_ponta.py).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable
from pathlib import Path

import pytest

from mercadofacil import cli, estagios
from mercadofacil.estagios import pipeline

SRC = Path(__file__).resolve().parents[1] / "src"
ORDEM = ["nosql", "nlp", "ml", "stream", "rdd", "sql", "dw"]
CHAVES = {
    "event_counts", "products_por_categoria", "usuarios_com_receita",
    "categorias_ranqueadas", "top_category", "ml_accuracy", "sentiment_counts",
}
ENTRADAS = ["products.json", "reviews.jsonl", "features.parquet",
            "events.jsonl", "events.parquet", "products.parquet"]

# Ranking falso com ranks 1..10, gravado com o rank 10 primeiro. Os nomes
# vão no sentido contrário do rank (rank 1 → k10), então nem a ordem do
# arquivo, nem a ordem alfabética, nem o rank como texto ("10" < "2") dão a
# resposta certa.
RANKING_DW = [(f"k{11 - r:02d}", r) for r in [10, *range(1, 10)]]
ESPERADO_DW = [f"k{11 - r:02d}" for r in range(1, 11)]

# Saídas prontas. O rank "10" antes do "2" pega uma ordenação por texto; o
# sentimento sem "neu" pega a chave que precisa aparecer com 0; o BOM no
# começo de um CSV pega a leitura sem utf-8-sig; a linha vazia no fim do
# rdd não pode contar como usuário.
SAIDAS_PADRAO: dict[str, str] = {
    "nosql": '{"books": 2, "toys": 1}\n',
    "nlp": "review_id,tokens,sentiment\nr1,a,pos\nr2,b,neg\nr3,c,pos\n",
    "ml": '{"accuracy": 0.75}\n',
    "stream": "﻿event_type,count\nclick,7\npurchase,3\n",
    "rdd": "user_id,revenue\nu1,10.00\nu2,5.00\n\n",
    "sql": "category,revenue\nbooks,10.00\ntoys,5.00\n",
    "dw": "category,revenue,rank\n" + "".join(f"{c},1.00,{r}\n" for c, r in RANKING_DW),
}


@pytest.fixture
def entrada(tmp_path: Path) -> Path:
    """Diretório bruto falso: os 6 arquivos existem (vazios)."""
    pasta = tmp_path / "bruto"
    pasta.mkdir()
    for nome in ENTRADAS:
        (pasta / nome).touch()
    return pasta


class Falsos:
    """Troca ``estagios.carregar`` por estágios que gravam saídas prontas."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.chamadas: list[tuple[str, Path, Path]] = []
        self.saidas = dict(SAIDAS_PADRAO)
        self.falhar: dict[str, Exception] = {}
        self.nao_gravar: set[str] = set()
        self._original = estagios.carregar
        monkeypatch.setattr(estagios, "carregar", self._carregar)

    def _carregar(self, nome: str) -> Callable[[Path, Path], None]:
        if nome == "pipeline":  # a CLI carrega o próprio pipeline pelo mesmo caminho
            return self._original(nome)

        def executar(origem: Path, destino: Path) -> None:
            self.chamadas.append((nome, origem, destino))
            if nome in self.falhar:
                raise self.falhar[nome]
            if nome not in self.nao_gravar:
                destino.write_text(self.saidas[nome], encoding="utf-8")
        return executar

    @property
    def nomes(self) -> list[str]:
        return [nome for nome, _, _ in self.chamadas]


@pytest.fixture
def falsos(monkeypatch: pytest.MonkeyPatch) -> Falsos:
    return Falsos(monkeypatch)


def _rodar(entrada: Path, saida: Path) -> int:
    return cli.main(["pipeline", "--input", str(entrada), "--output", str(saida)])


def _resumo(saida: Path) -> dict:
    return json.loads(saida.read_text(encoding="utf-8"))


# ------------------------------------------------------------ ordem e encadeamento
def test_executa_os_sete_estagios_na_ordem(entrada: Path, falsos: Falsos, tmp_path: Path) -> None:
    assert _rodar(entrada, tmp_path / "pipeline_summary.json") == 0
    assert falsos.nomes == ORDEM


def test_dw_recebe_o_arquivo_gravado_pelo_sql(entrada: Path, falsos: Falsos,
                                              tmp_path: Path) -> None:
    assert _rodar(entrada, tmp_path / "resumo.json") == 0
    por_nome = {nome: (origem, destino) for nome, origem, destino in falsos.chamadas}
    assert por_nome["dw"][0] == por_nome["sql"][1]
    assert por_nome["sql"][1].name == "revenue_by_category.csv"
    # Todos os outros leem o diretório bruto.
    assert all(por_nome[n][0] == entrada for n in ORDEM if n != "dw")


def test_saidas_intermediarias_ficam_fora_do_output(entrada: Path, falsos: Falsos,
                                                    tmp_path: Path) -> None:
    pasta_saida = tmp_path / "saida"
    assert _rodar(entrada, pasta_saida / "pipeline_summary.json") == 0
    assert [p.name for p in pasta_saida.iterdir()] == ["pipeline_summary.json"]
    temporario = falsos.chamadas[0][2].parent
    assert not temporario.exists(), "o diretório temporário deveria ter sido apagado"


# ------------------------------------------------------------ derivação das chaves
def test_resumo_tem_exatamente_as_sete_chaves_e_valores(entrada: Path, falsos: Falsos,
                                                        tmp_path: Path) -> None:
    saida = tmp_path / "pipeline_summary.json"
    assert _rodar(entrada, saida) == 0
    resumo = _resumo(saida)
    assert set(resumo) == CHAVES
    assert resumo == {
        "event_counts": {"click": 7, "purchase": 3},
        "products_por_categoria": {"books": 2, "toys": 1},
        "usuarios_com_receita": 2,
        "categorias_ranqueadas": ESPERADO_DW,
        "top_category": "k10",
        "ml_accuracy": 0.75,
        "sentiment_counts": {"neg": 1, "neu": 0, "pos": 2},
    }


def test_tipos_das_chaves(entrada: Path, falsos: Falsos, tmp_path: Path) -> None:
    # type(...) is, e não isinstance: bool passaria por int.
    falsos.saidas["ml"] = '{"accuracy": 1}\n'  # inteiro no JSON vira float
    saida = tmp_path / "resumo.json"
    assert _rodar(entrada, saida) == 0
    resumo = _resumo(saida)
    assert type(resumo["usuarios_com_receita"]) is int
    assert type(resumo["ml_accuracy"]) is float and resumo["ml_accuracy"] == 1.0
    assert type(resumo["top_category"]) is str
    assert all(type(v) is int for v in resumo["event_counts"].values())
    assert all(type(v) is int for v in resumo["sentiment_counts"].values())
    assert list(resumo["sentiment_counts"]) == ["neg", "neu", "pos"]


def test_chaves_gravadas_em_ordem_alfabetica(entrada: Path, falsos: Falsos,
                                             tmp_path: Path) -> None:
    saida = tmp_path / "resumo.json"
    assert _rodar(entrada, saida) == 0
    assert list(_resumo(saida)) == sorted(CHAVES)


def test_sem_categorias_top_category_fica_null(entrada: Path, falsos: Falsos,
                                               tmp_path: Path) -> None:
    falsos.saidas["dw"] = "category,revenue,rank\n"
    saida = tmp_path / "resumo.json"
    assert _rodar(entrada, saida) == 0
    resumo = _resumo(saida)
    assert resumo["categorias_ranqueadas"] == [] and resumo["top_category"] is None


# ------------------------------------------------------------ falhas
def test_falha_no_meio_para_o_pipeline_e_nao_grava(entrada: Path, falsos: Falsos,
                                                   tmp_path: Path,
                                                   caplog: pytest.LogCaptureFixture) -> None:
    falsos.falhar["sql"] = RuntimeError("falha simulada")
    saida = tmp_path / "pipeline_summary.json"
    with caplog.at_level(logging.INFO, logger="mercadofacil"):
        assert _rodar(entrada, saida) == 1
    assert falsos.nomes == ORDEM[:ORDEM.index("sql") + 1], "o dw não pode rodar"
    assert not saida.exists()
    assert not falsos.chamadas[0][2].parent.exists(), "temporário não foi apagado"
    assert any("estágio 'sql' falhou" in r.getMessage() for r in caplog.records)


def test_estagio_que_nao_grava_a_saida_e_falha(entrada: Path, falsos: Falsos,
                                               tmp_path: Path) -> None:
    falsos.nao_gravar.add("nlp")
    saida = tmp_path / "resumo.json"
    assert _rodar(entrada, saida) == 1
    assert falsos.nomes == ["nosql", "nlp"]
    assert not saida.exists()


@pytest.mark.parametrize("faltando", ENTRADAS)
def test_arquivo_faltando_falha_antes_de_qualquer_estagio(entrada: Path, falsos: Falsos,
                                                          tmp_path: Path, faltando: str,
                                                          caplog: pytest.LogCaptureFixture
                                                          ) -> None:
    (entrada / faltando).unlink()
    with caplog.at_level(logging.ERROR, logger="mercadofacil"):
        assert _rodar(entrada, tmp_path / "resumo.json") == 1
    assert falsos.nomes == []
    assert faltando in caplog.text


def test_entrada_arquivo_em_vez_de_diretorio(entrada: Path, falsos: Falsos,
                                            tmp_path: Path) -> None:
    assert _rodar(entrada / "events.jsonl", tmp_path / "resumo.json") == 1
    assert falsos.nomes == []


@pytest.mark.parametrize(
    ("estagio", "conteudo"),
    [
        ("nlp", "review_id,tokens,sentiment\nr1,a,positivo\n"),   # rótulo desconhecido
        ("stream", "event_type,count\nclick,7.5\n"),              # contagem não inteira
        ("ml", '{"accuracy": true}\n'),                           # bool não é acurácia
        ("ml", '{"acc": 0.5}\n'),                                 # chave ausente
        ("dw", "category,revenue\na,1.00\n"),                     # sem a coluna rank
        ("nosql", "[1, 2]\n"),                                    # não é objeto
        ("nosql", '{"a": "2"}\n'),                               # contagem em texto
        ("nosql", '{"a": true}\n'),                              # bool não é contagem
        ("nosql", '{"a": -1}\n'),                                # contagem negativa
        ("stream", "event_type,count\nclick,-3\n"),             # contagem negativa
        ("dw", "category,revenue,rank\na,1.00,0\nb,1.00,1\n"),  # rank começa em 0
        ("dw", "category,revenue,rank\na,1.00,1\nb,1.00,3\n"),  # buraco no rank
        ("dw", "category,revenue,rank\na,1.00,1\nb,1.00,1\n"),  # rank repetido
        ("dw", "category,revenue,rank\na,1.00,2\n"),             # sem o rank 1
    ],
)
def test_saida_inesperada_de_um_estagio_falha_sem_gravar(entrada: Path, falsos: Falsos,
                                                         tmp_path: Path, estagio: str,
                                                         conteudo: str) -> None:
    falsos.saidas[estagio] = conteudo
    saida = tmp_path / "resumo.json"
    assert _rodar(entrada, saida) == 1
    assert not saida.exists()


def test_entradas_exigidas_batem_com_os_modulos() -> None:
    # O pipeline usa nomes literais (para não importar os estágios cedo); eles
    # precisam continuar iguais às constantes que cada estágio usa para ler.
    from mercadofacil.estagios import ml, nlp, nosql, rdd, sql, stream

    dos_modulos = {nosql.NOME_ARQUIVO, nlp.NOME_ARQUIVO, ml.NOME_ARQUIVO,
                   stream.NOME_ARQUIVO, rdd.NOME_ARQUIVO,
                   sql.ARQUIVO_EVENTOS, sql.ARQUIVO_PRODUTOS}
    assert set(pipeline.ENTRADAS_EXIGIDAS) == dos_modulos == set(ENTRADAS)
    assert len(pipeline.ENTRADAS_EXIGIDAS) == len(set(pipeline.ENTRADAS_EXIGIDAS))


def test_pipeline_nao_importa_os_estagios_no_carregamento() -> None:
    # Importar pandas/sklearn antes da conferência tornaria a falha cara e
    # tiraria o import do relógio de cada estágio. Roda num processo novo,
    # porque neste os módulos já foram importados por outros testes.
    import subprocess
    import sys

    codigo = (
        "import sys; import mercadofacil.estagios.pipeline; "
        "carregados = [m for m in ('pandas', 'sklearn', 'pyspark', "
        "'mercadofacil.estagios.ml', 'mercadofacil.estagios.sql') if m in sys.modules]; "
        "print(carregados); sys.exit(1 if carregados else 0)"
    )
    resultado = subprocess.run([sys.executable, "-c", codigo], capture_output=True, text=True,
                               env={**os.environ, "PYTHONPATH": str(SRC)})
    assert resultado.returncode == 0, resultado.stdout + resultado.stderr
