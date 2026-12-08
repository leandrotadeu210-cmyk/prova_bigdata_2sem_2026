#!/usr/bin/env bash
# Interface de Execução da prova:
#   ./run.sh <estagio> --input <entrada> --output <saida>
#   ./run.sh api --input <diretorio> [--port <porta>]
# Funciona a partir de qualquer diretório: resolve a raiz pelo caminho do script.
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PYTHONPATH="${RAIZ}/src${PYTHONPATH:+:${PYTHONPATH}}"

PY="${PYTHON:-python3}"
if ! command -v "${PY}" >/dev/null 2>&1; then
    PY="python"
fi
# Os workers do Spark precisam usar o mesmo interpretador do driver.
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-${PY}}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-${PY}}"

exec "${PY}" -m mercadofacil "$@"
