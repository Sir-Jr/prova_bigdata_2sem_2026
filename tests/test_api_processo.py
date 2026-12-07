"""Ciclo de vida da API como processo próprio, subida pelo run.sh.

Prova o que a thread do pytest não prova: prontidão dentro de 30 s, SIGTERM e
Ctrl+C com encerramento limpo (código 0), porta em uso e arquivo faltando
(código 1, sem abrir a porta) e stdout vazio. A porta é a 0: o sistema
escolhe uma livre e o teste lê a porta real no log, sem corrida.
"""

from __future__ import annotations

import http.client
import os
import queue
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from test_api import _gravar_entrada

RUN_SH = Path(__file__).resolve().parents[1] / "run.sh"
PRAZO_PRONTA = 30.0  # contrato: responder em /health em até 30 s
PRAZO_ENCERRAR = 5.0
PRONTA = re.compile(r"API pronta em http://0\.0\.0\.0:(\d+)")


class Api:
    """Processo ``./run.sh api`` com o stderr lido numa thread."""

    def __init__(self, entrada: Path, porta: str = "0") -> None:
        self.inicio = time.monotonic()
        self.processo = subprocess.Popen(
            [str(RUN_SH), "api", "--input", str(entrada), "--port", porta],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env={**os.environ, "PYTHON": sys.executable},
        )
        self.linhas: list[str] = []
        self._fila: queue.Queue[str | None] = queue.Queue()
        self._leitor = threading.Thread(target=self._ler_stderr, daemon=True)
        self._leitor.start()

    def _ler_stderr(self) -> None:
        assert self.processo.stderr is not None
        for linha in self.processo.stderr:
            self.linhas.append(linha)
            self._fila.put(linha)
        self._fila.put(None)

    def porta_anunciada(self) -> int:
        """Espera a linha "API pronta" (ou o fim do processo) até o prazo."""
        while (resta := PRAZO_PRONTA - (time.monotonic() - self.inicio)) > 0:
            try:
                linha = self._fila.get(timeout=resta)
            except queue.Empty:
                break
            if linha is None:
                pytest.fail("a API terminou antes de ficar pronta:\n" + self.log)
            if achado := PRONTA.search(linha):
                return int(achado.group(1))
        pytest.fail("a API não anunciou a porta no prazo:\n" + self.log)

    def esperar_health(self, porta: int) -> float:
        """Consulta /health até responder 200; devolve o tempo desde o início."""
        while time.monotonic() - self.inicio < PRAZO_PRONTA:
            try:
                conexao = http.client.HTTPConnection("127.0.0.1", porta, timeout=1)
                conexao.request("GET", "/health")
                if conexao.getresponse().status == 200:
                    return time.monotonic() - self.inicio
            except OSError:
                pass
            time.sleep(0.05)
        pytest.fail("/health não respondeu em 30 s:\n" + self.log)

    def esperar_fim(self, prazo: float) -> int:
        """Código de saída, depois de o stderr ter sido lido até o fim."""
        codigo = self.processo.wait(timeout=prazo)
        self._leitor.join(timeout=prazo)
        return codigo

    def encerrar(self, sinal: int) -> int:
        self.processo.send_signal(sinal)
        return self.esperar_fim(PRAZO_ENCERRAR)

    @property
    def log(self) -> str:
        return "".join(self.linhas)

    def matar(self) -> None:
        if self.processo.poll() is None:
            self.processo.kill()
            self.processo.wait()


@pytest.fixture
def entrada(tmp_path: Path) -> Path:
    return _gravar_entrada(tmp_path / "entrada")


@pytest.fixture
def apis() -> Iterator[list[Api]]:
    criadas: list[Api] = []
    yield criadas
    for a in criadas:
        a.matar()


def _subir(apis: list[Api], entrada: Path, porta: str = "0") -> Api:
    a = Api(entrada, porta)
    apis.append(a)
    return a


def _porta_fechada(porta: int) -> bool:
    try:
        socket.create_connection(("127.0.0.1", porta), timeout=1).close()
    except OSError:
        return True
    return False


@pytest.mark.parametrize("sinal", [signal.SIGTERM, signal.SIGINT])
def test_fica_pronta_e_encerra_limpo_com_codigo_zero(entrada: Path, apis: list[Api],
                                                     sinal: signal.Signals) -> None:
    a = _subir(apis, entrada)
    porta = a.porta_anunciada()
    pronta_em = a.esperar_health(porta)
    assert pronta_em < PRAZO_PRONTA
    assert a.encerrar(sinal) == 0
    assert f"API encerrada ({sinal.name})" in a.log
    assert _porta_fechada(porta)
    assert a.processo.stdout is not None and a.processo.stdout.read() == ""


def test_encerra_mesmo_com_conexao_pendurada(entrada: Path, apis: list[Api]) -> None:
    # As threads das conexões são daemon: uma conexão aberta não segura o fim.
    a = _subir(apis, entrada)
    porta = a.porta_anunciada()
    a.esperar_health(porta)
    with socket.create_connection(("127.0.0.1", porta), timeout=5) as pendurada:
        pendurada.sendall(b"GET /health HTTP/1.1\r\n")
        inicio = time.monotonic()
        assert a.encerrar(signal.SIGTERM) == 0
    assert time.monotonic() - inicio < PRAZO_ENCERRAR


def test_porta_em_uso_codigo_um(entrada: Path, apis: list[Api]) -> None:
    with socket.socket() as ocupante:
        ocupante.bind(("0.0.0.0", 0))
        ocupante.listen()
        a = _subir(apis, entrada, str(ocupante.getsockname()[1]))
        assert a.esperar_fim(PRAZO_PRONTA) == 1
    assert "não foi possível escutar" in a.log
    assert "API pronta" not in a.log


def test_arquivo_faltando_codigo_um_sem_abrir_a_porta(entrada: Path, apis: list[Api]) -> None:
    (entrada / "dashboard_dataset.csv").unlink()
    a = _subir(apis, entrada)
    assert a.esperar_fim(PRAZO_PRONTA) == 1
    assert "dashboard_dataset.csv não encontrado" in a.log
    assert "API pronta" not in a.log
