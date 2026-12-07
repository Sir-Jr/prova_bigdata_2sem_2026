# Ambiente de TESTE do job de ETL com o Spark do AWS Glue 4.0 (3.3). NÃO é o
# ambiente da prova: fica fora da raiz para a correção não construí-lo. Serve
# para provar que o job, testado localmente no Spark 3.5.1 da prova, também
# roda e dá o mesmo resultado na versão do Glue.
#
# Construir (precisa de rede uma vez, para o pip):
#   docker build -t mercadofacil-spark33 aws-lab/scripts/imagem_spark33
# Testar o job (sem rede, repositório montado só para leitura):
#   docker run --rm --network none -v "$PWD:/app:ro" -w /app \
#     mercadofacil-spark33 python -m pytest -q -p no:cacheprovider tests/test_etl.py

# Mesma base fixada por digest da imagem dos gráficos.
FROM python:3.10-slim-bookworm@sha256:5be5aaecb962a41567bc8041f1e9e3432cb085b037fe057f9a562630b2e4b370

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    JAVA_HOME=/usr/lib/jvm/java-17 \
    SPARK_LOCAL_IP=127.0.0.1 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

# JDK 17 como na imagem da prova. A versão do Java do Glue não foi conferida aqui:
# o que este ambiente fixa é a versão do Spark.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk-headless \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" "${JAVA_HOME}" \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements-spark33.txt
RUN pip install -r /tmp/requirements-spark33.txt && pip check

WORKDIR /app
