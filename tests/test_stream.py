"""Testes do estágio stream (Spark Structured Streaming)."""

from __future__ import annotations

import csv
import json
import logging
import tempfile
from collections import Counter
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from mercadofacil import cli  # noqa: E402
from mercadofacil.estagios import stream  # noqa: E402
from mercadofacil.spark import sessao_spark  # noqa: E402

AMOSTRA = Path(__file__).resolve().parents[1] / "data" / "amostra"
EVENTOS = AMOSTRA / "events.jsonl"


def _oraculo(arquivo: Path) -> dict[str, int]:
    """Contagem independente, em lote, só com a biblioteca padrão."""
    tipos: Counter[str] = Counter()
    for linha in arquivo.read_text(encoding="utf-8").splitlines():
        if linha.strip():
            tipos[json.loads(linha)["event_type"]] += 1
    return dict(tipos)


def _ler_csv(caminho: Path) -> list[list[str]]:
    with caminho.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


def _rodar(origem: Path, tmp_path: Path) -> list[list[str]]:
    destino = tmp_path / "event_counts.csv"
    assert cli.main(["stream", "--input", str(origem), "--output", str(destino)]) == 0
    assert b"\r" not in destino.read_bytes()
    return _ler_csv(destino)


# ------------------------------------------------------------------ produtor
def test_produtor_divide_sem_alterar_bytes(tmp_path: Path) -> None:
    pasta = tmp_path / "chegada"
    assert stream.produzir_partes(EVENTOS, pasta, 20) == 3
    partes = sorted(pasta.glob("parte-*.jsonl"))
    assert [p.name for p in partes] == [f"parte-0000{i}.jsonl" for i in range(3)]
    assert b"".join(p.read_bytes() for p in partes) == EVENTOS.read_bytes()
    assert not list(pasta.glob(".*.tmp")), "não pode sobrar parte temporária"


def test_produtor_ultima_parte_menor_e_sem_quebra_final(tmp_path: Path) -> None:
    origem = tmp_path / "e.jsonl"
    origem.write_bytes(b'{"a":1}\n{"a":2}\n{"a":3}')
    pasta = tmp_path / "chegada"
    assert stream.produzir_partes(origem, pasta, 2) == 2
    assert (pasta / "parte-00001.jsonl").read_bytes() == b'{"a":3}'


# ------------------------------------------------------------------ consumidor
def test_fluxo_tem_varios_microbatches_e_estado_acumulado() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        chegada = Path(tmp) / "chegada"
        stream.produzir_partes(EVENTOS, chegada, 20)
        with sessao_spark("teste-stream") as spark:
            resultado = stream.consumir_fluxo(spark, chegada, Path(tmp) / "ck")

    assert resultado.contagens == _oraculo(EVENTOS)
    assert resultado.descartadas == 0
    # Fluxo, não lote: 3 micro-batches de 20 eventos cada.
    assert [lote.batch_id for lote in resultado.lotes] == [0, 1, 2]
    assert [lote.eventos_lidos for lote in resultado.lotes] == [20, 20, 20]
    # Estado acumulado entre batches: cada contagem só cresce, e o total de
    # cada batch é a soma de tudo o que já entrou.
    for anterior, atual in zip(resultado.lotes, resultado.lotes[1:]):
        for tipo, total in anterior.acumulado.items():
            assert atual.acumulado[tipo] >= total
    totais = [sum(lote.acumulado.values()) for lote in resultado.lotes]
    assert totais == [20, 40, 60]


def test_microbatches_respeitam_a_ordem_de_chegada(tmp_path: Path) -> None:
    # Regressão: com mtimes iguais, a fonte lia as partes fora de ordem.
    # O acumulado do batch k tem de ser a contagem das partes 0..k.
    linhas = EVENTOS.read_text(encoding="utf-8").splitlines()
    esperado: list[dict[str, int]] = []
    tipos: Counter[str] = Counter()
    for inicio in range(0, len(linhas), 20):
        tipos.update(json.loads(linha)["event_type"] for linha in linhas[inicio:inicio + 20])
        esperado.append(dict(tipos))

    chegada = tmp_path / "chegada"
    stream.produzir_partes(EVENTOS, chegada, 20)
    with sessao_spark("teste-ordem") as spark:
        resultado = stream.consumir_fluxo(spark, chegada, tmp_path / "ck")
    assert [lote.acumulado for lote in resultado.lotes] == esperado


def test_checkpoint_reaproveitado_nao_le_de_novo() -> None:
    # Documenta por que o estágio usa um checkpoint novo a cada execução.
    with tempfile.TemporaryDirectory() as tmp:
        chegada, ck = Path(tmp) / "chegada", Path(tmp) / "ck"
        stream.produzir_partes(EVENTOS, chegada, 20)
        with sessao_spark("teste-checkpoint") as spark:
            primeira = stream.consumir_fluxo(spark, chegada, ck)
            segunda = stream.consumir_fluxo(spark, chegada, ck)
    assert sum(primeira.contagens.values()) == 60
    assert sum(lote.eventos_lidos for lote in segunda.lotes) == 0


# ------------------------------------------------------------------ estágio (CLI)
@pytest.mark.parametrize("entrada", ["arquivo", "diretorio"])
def test_estagio_na_amostra(entrada: str, tmp_path: Path) -> None:
    origem = EVENTOS if entrada == "arquivo" else AMOSTRA
    linhas = _rodar(origem, tmp_path)
    assert linhas[0] == ["event_type", "count"]
    corpo = [(tipo, int(total)) for tipo, total in linhas[1:]]
    assert dict(corpo) == _oraculo(EVENTOS)
    assert [tipo for tipo, _ in corpo] == sorted(tipo for tipo, _ in corpo)


def test_estagio_duas_execucoes_dao_o_mesmo_resultado(tmp_path: Path) -> None:
    primeira = _rodar(EVENTOS, tmp_path / "a")
    segunda = _rodar(EVENTOS, tmp_path / "b")
    assert primeira == segunda


def test_estagio_linhas_invalidas_ficam_fora_e_vao_para_o_log(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    origem = tmp_path / "events.jsonl"
    origem.write_text(
        '{"event_type": "view"}\n'
        '{"event_type": "view"}\n'
        '{"event_type": "click"}\n'      # tipo fora do domínio conhecido: é contado
        '{"event_type": "view", "price": "abc"}\n'  # campo de tipo errado: só ele vira nulo
        "isto não é json\n"              # inválida
        "\n"                             # linha vazia: ignorada pelo leitor
        '{"event_type": null}\n'         # sem tipo
        '{"event_type": ""}\n'           # tipo vazio = sem tipo
        '{"user_id": 1}\n',              # sem o campo
        encoding="utf-8",
    )
    with caplog.at_level(logging.WARNING, logger="mercadofacil.stream"):
        linhas = _rodar(origem, tmp_path)
    assert linhas == [["event_type", "count"], ["click", "1"], ["view", "3"]]
    assert "4 linhas descartadas" in caplog.text


def test_falha_dentro_do_fluxo_vira_codigo_1_sem_saida(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    def explode(tabela: object) -> dict:
        raise RuntimeError("falha simulada no micro-batch")

    # A função roda dentro do foreachBatch, no meio da query.
    monkeypatch.setattr(stream, "_tabela_acumulada", explode)
    destino = tmp_path / "event_counts.csv"
    with caplog.at_level(logging.ERROR):
        codigo = cli.main(["stream", "--input", str(EVENTOS), "--output", str(destino)])
    assert codigo == 1
    assert not destino.exists()
    assert "StreamingQueryException" in caplog.text
    assert "falha simulada no micro-batch" in caplog.text


def test_estagio_arquivo_vazio_grava_so_cabecalho(tmp_path: Path) -> None:
    origem = tmp_path / "events.jsonl"
    origem.write_bytes(b"")
    assert _rodar(origem, tmp_path) == [["event_type", "count"]]


def test_estagio_diretorio_sem_events_falha(tmp_path: Path) -> None:
    destino = tmp_path / "event_counts.csv"
    assert cli.main(["stream", "--input", str(tmp_path), "--output", str(destino)]) == 1
    assert not destino.exists()
