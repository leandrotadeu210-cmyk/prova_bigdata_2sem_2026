#!/usr/bin/env bash
# Gera o dataset em escala em aws-lab/data/escala (fora do Git, ver .gitignore).
#
# Uso:
#   aws-lab/scripts/01_gerar_dados.sh            # 5.000.000 eventos (padrão do gerador)
#   aws-lab/scripts/01_gerar_dados.sh 200000     # volume pequeno: rode este primeiro
#
# Não altera data/amostra/ nem gerar_dados.py: só chama o gerador.
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${RAIZ}"

PY="${PYTHON:-python3}"
command -v "${PY}" >/dev/null 2>&1 || PY="python"
SAIDA="${SAIDA:-aws-lab/data/escala}"
SEED="${SEED:-42}"

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] gerando dataset em ${SAIDA} (seed=${SEED}, volume=${1:-padrão})"
rm -rf "${SAIDA}"
if [[ $# -ge 1 ]]; then
    "${PY}" gerar_dados.py --modo escala --seed "${SEED}" --volume "$1" --saida "${SAIDA}"
else
    "${PY}" gerar_dados.py --modo escala --seed "${SEED}" --saida "${SAIDA}"
fi
du -sh "${SAIDA}"/* "${SAIDA}"
