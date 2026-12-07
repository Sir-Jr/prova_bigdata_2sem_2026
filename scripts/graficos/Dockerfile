# Ambiente dos gráficos de docs/visualizacao.md. NÃO é o ambiente da prova:
# fica fora da raiz para a correção não construí-lo. O matplotlib não está no
# requirements.txt da prova, e acrescentá-lo lá mudaria o ambiente pedido.
#
# Construir (precisa de rede uma vez, para o pip):
#   docker build -t mercadofacil-graficos scripts/graficos
# Gerar os PNG (sem rede), a partir do CSV versionado:
#   docker run --rm --network none --user "$(id -u):$(id -g)" -v "$PWD:/app" -w /app \
#     mercadofacil-graficos python scripts/graficos/graficos.py

# Imagem base fixada por digest: a tag 3.10-slim-bookworm muda com o tempo.
FROM python:3.10-slim-bookworm@sha256:5be5aaecb962a41567bc8041f1e9e3432cb085b037fe057f9a562630b2e4b370

ENV PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    MPLCONFIGDIR=/tmp/matplotlib

COPY requirements.txt /tmp/requirements-graficos.txt
RUN pip install -r /tmp/requirements-graficos.txt && pip check
