"""Teste de fumaça do ambiente Spark: JVM, sessão local e configuração."""

from __future__ import annotations

import sys

import pytest

pyspark = pytest.importorskip("pyspark")

from mercadofacil.spark import PARTICOES_SHUFFLE, sessao_spark  # noqa: E402


def test_versoes_do_ambiente() -> None:
    assert sys.version_info[:2] == (3, 10)
    assert pyspark.__version__ == "3.5.1"


def test_jdk_17_completo() -> None:
    # O enunciado pede JDK 17, não só o runtime: o compilador javac precisa existir.
    import shutil
    import subprocess

    javac = shutil.which("javac")
    if javac is None:
        pytest.fail("javac não encontrado: instalado só o JRE, e não o JDK")
    r = subprocess.run([javac, "-version"], capture_output=True, text=True, timeout=30)
    assert r.returncode == 0
    assert (r.stdout + r.stderr).strip().startswith("javac 17.")


def test_sessao_sem_rede_nao_polui_a_saida() -> None:
    # Regressão: com --network none o hostname não resolve e o log4j imprimia
    # um stack trace de UnknownHostException no stdout a cada sessão.
    import os
    import subprocess
    from pathlib import Path

    src = Path(__file__).resolve().parents[1] / "src"
    codigo = (
        "from mercadofacil.spark import sessao_spark\n"
        "with sessao_spark() as s:\n"
        "    print(s.range(10).count())\n"
    )
    r = subprocess.run(
        [sys.executable, "-c", codigo],
        env={**os.environ, "PYTHONPATH": str(src)},
        capture_output=True, text=True, timeout=120,
    )
    assert r.returncode == 0, r.stderr
    assert r.stdout == "10\n"
    assert "UnknownHostException" not in r.stderr


def test_sessao_local_sobe_e_processa() -> None:
    with sessao_spark("teste-ambiente") as spark:
        conf = spark.sparkContext.getConf()
        assert spark.sparkContext.master == "local[*]"
        assert conf.get("spark.ui.enabled") == "false"
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        assert spark.conf.get("spark.sql.shuffle.partitions") == str(PARTICOES_SHUFFLE)
        assert spark.version.startswith("3.5.1")
        # Versão 17 da JVM, lida pela própria sessão.
        versao_java = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
        assert versao_java.split(".")[0] == "17"

        # DataFrame + agregação (shuffle) e RDD com reduceByKey (workers Python).
        df = spark.createDataFrame([("a", 1.0), ("b", 2.5), ("a", 3.0)], ["k", "v"])
        resultado = {r["k"]: r["s"] for r in df.groupBy("k").sum("v")
                     .withColumnRenamed("sum(v)", "s").collect()}
        assert resultado == {"a": 4.0, "b": 2.5}

        rdd = spark.sparkContext.parallelize(["x", "y", "x"], 2)
        contagem = dict(rdd.map(lambda p: (p, 1)).reduceByKey(lambda a, b: a + b).collect())
        assert contagem == {"x": 2, "y": 1}
