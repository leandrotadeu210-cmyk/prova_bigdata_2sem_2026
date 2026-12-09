#!/usr/bin/env bash
# Executa o job ETL LOCALMENTE (sem AWS) sobre um volume pequeno.
#
# Passos:
#   1. gera o dataset em modo escala com volume reduzido em aws-lab/data/local/raw
#      (aws-lab/data/ está no .gitignore);
#   2. acrescenta events_sujos.jsonl e reviews_sujos.jsonl (arquivos SEPARADOS;
#      os do gerador não são tocados) para exercitar a quarentena;
#   3. roda aws-lab/job/etl_job.py com master local[*] (log em execucao.log);
#   4. confere a gold e a quarentena com aws-lab/job/conferir_local.py.
#
# Requisitos: Python 3.10 com as versões de requirements.txt (pyspark 3.5.1,
# pandas, pyarrow) e JDK 17 no PATH/JAVA_HOME - por exemplo, o container do
# Dockerfile da raiz.
#
# Uso (de qualquer diretório):
#   aws-lab/job/rodar_local.sh                 # 20000 eventos
#   VOLUME=100000 aws-lab/job/rodar_local.sh
#   PYTHON=/caminho/python3.10 aws-lab/job/rodar_local.sh
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${RAIZ}"

PY="${PYTHON:-python3}"
command -v "${PY}" >/dev/null 2>&1 || PY="python"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-${PY}}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-${PY}}"

VOLUME="${VOLUME:-20000}"
SEED="${SEED:-42}"
DADOS="aws-lab/data/local"

echo "[rodar_local] limpando ${DADOS}"
rm -rf "${DADOS}"
mkdir -p "${DADOS}"

echo "[rodar_local] gerando dataset: volume=${VOLUME} seed=${SEED}"
"${PY}" gerar_dados.py --modo escala --seed "${SEED}" --volume "${VOLUME}" --saida "${DADOS}/raw"

echo "[rodar_local] injetando registros sujos (arquivos separados)"
"${PY}" aws-lab/job/gerar_sujos.py --raw "${DADOS}/raw" --esperado "${DADOS}/sujos_esperado.json"

echo "[rodar_local] executando o job (log em ${DADOS}/execucao.log)"
inicio=$(date +%s)
"${PY}" aws-lab/job/etl_job.py \
    --raw "${DADOS}/raw" \
    --silver "${DADOS}/silver" \
    --gold "${DADOS}/gold" \
    --quarentena "${DADOS}/quarentena" 2>&1 | tee "${DADOS}/execucao.log"
fim=$(date +%s)
echo "[rodar_local] job concluído em $((fim - inicio)) s"

echo "[rodar_local] conferindo resultados"
"${PY}" aws-lab/job/conferir_local.py \
    --raw "${DADOS}/raw" \
    --silver "${DADOS}/silver" \
    --gold "${DADOS}/gold" \
    --quarentena "${DADOS}/quarentena" \
    --esperado "${DADOS}/sujos_esperado.json"
