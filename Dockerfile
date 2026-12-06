# Ambiente de execução da prova: Python 3.10 + JDK 17 + bibliotecas do
# requirements.txt (pyspark 3.5.1 etc.). Escolhas justificadas em
# docs/DECISOES.md, seção "Ambiente".
#
# Construir:  docker build -t mercadofacil .
# Executar:   docker run --rm --network none mercadofacil ./run.sh <estagio> --input ... --output ...

# bookworm: o Debian trixie (base atual do python:3.10-slim) não tem o JDK 17.
FROM python:3.10-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONHASHSEED=0 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    JAVA_HOME=/usr/lib/jvm/java-17 \
    SPARK_LOCAL_IP=127.0.0.1 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

# JDK 17 completo, sem interface gráfica (headless): o enunciado pede JDK, não
# só o runtime (JRE). O link fixo /usr/lib/jvm/java-17 deixa o JAVA_HOME
# independente da arquitetura (amd64 ou arm64).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk-headless \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" "${JAVA_HOME}" \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependências antes do código: a camada do pip fica em cache entre builds.
COPY requirements.txt .
RUN pip install -r requirements.txt && pip check

COPY . .
RUN chmod +x run.sh

# Sem ENTRYPOINT: a correção executa ./run.sh dentro do container.
CMD ["bash"]
