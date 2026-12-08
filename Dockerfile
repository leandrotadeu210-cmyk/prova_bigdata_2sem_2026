# Ambiente da prova: Python 3.10 + JDK 17 + bibliotecas fixadas em requirements.txt.
# Bookworm é a versão do Debian em que o OpenJDK 17 está no repositório oficial.
FROM python:3.10-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# JDK 17 (headless: sem bibliotecas gráficas) e procps (os scripts do Spark usam `ps`).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

# JAVA_HOME independente da arquitetura (amd64/arm64).
ENV JAVA_HOME=/opt/java \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    SPARK_LOCAL_IP=127.0.0.1

WORKDIR /app

# Dependências primeiro, para aproveitar o cache de camadas.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
RUN chmod +x run.sh aws-lab/job/*.sh 2>/dev/null || chmod +x run.sh

# Porta padrão da API.
EXPOSE 8000

CMD ["bash"]
