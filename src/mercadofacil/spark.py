"""Criação da SparkSession local usada pelos estágios com Spark.

O ``pyspark`` é importado só dentro das funções, para que estágios sem Spark
(e o ``api``) não carreguem a JVM.
"""

from __future__ import annotations

import os
import socket
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from contextlib import contextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

# Poucas partições: a amostra tem dezenas de linhas; o padrão (200) só cria
# tarefas vazias e deixa cada estágio mais lento.
PARTICOES_SHUFFLE = 4


def _opcoes_java_sem_dns() -> str:
    """Opções da JVM para quando o nome da máquina não resolve.

    Com ``docker run --network none``, o hostname do container não resolve e o
    log4j do Spark imprime um stack trace de ``UnknownHostException`` no stdout
    a cada sessão (o Spark funciona, mas a saída fica poluída). Nesse caso,
    apontamos a JVM para um arquivo de hosts próprio, que mapeia o hostname
    para o loopback. Nada do sistema é alterado. Com DNS funcionando, nada
    muda.
    """
    nome = socket.gethostname()
    try:
        socket.gethostbyname(nome)
        return ""
    except OSError:
        pass
    # Um arquivo por processo: estágios em paralelo não disputam o mesmo.
    arquivo = Path(tempfile.gettempdir()) / f"mercadofacil-hosts-{os.getpid()}"
    arquivo.write_text(f"127.0.0.1 localhost {nome}\n", encoding="utf-8")
    return f"-Djdk.net.hosts.file={arquivo}"


def _exportar_pacote_para_workers() -> None:
    """Garante que a pasta que contém ``mercadofacil`` esteja no PYTHONPATH."""
    raiz = str(Path(__file__).resolve().parents[1])  # .../src
    atuais = [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    if raiz not in atuais:
        os.environ["PYTHONPATH"] = os.pathsep.join([raiz, *atuais])


def criar_sessao(nome_app: str = "mercadofacil") -> "SparkSession":
    """Cria (ou reaproveita) uma SparkSession ``local[*]`` sem rede e sem UI."""
    # Container sem rede: força o loopback para o Spark não depender do DNS.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Driver e workers Python usam o mesmo interpretador.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    # Os workers Python (map/filter de RDD) importam funções deste pacote pelo
    # nome. Eles herdam o PYTHONPATH do ambiente, não o sys.path do driver: o
    # run.sh já o exporta, mas o pytest (pythonpath no pytest.ini) não.
    _exportar_pacote_para_workers()

    from pyspark.sql import SparkSession

    construtor = SparkSession.builder
    opcoes_java = _opcoes_java_sem_dns()
    if opcoes_java:
        construtor = construtor.config("spark.driver.extraJavaOptions", opcoes_java)

    sessao = (
        construtor.master("local[*]")
        .appName(nome_app)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(PARTICOES_SHUFFLE))
        .getOrCreate()
    )
    sessao.sparkContext.setLogLevel("ERROR")
    return sessao


@contextmanager
def sessao_spark(nome_app: str = "mercadofacil") -> Iterator["SparkSession"]:
    """Abre uma SparkSession e garante o ``stop()`` mesmo em caso de erro."""
    sessao = criar_sessao(nome_app)
    try:
        yield sessao
    finally:
        sessao.stop()
