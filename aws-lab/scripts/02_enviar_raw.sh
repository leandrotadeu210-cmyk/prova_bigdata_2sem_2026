#!/usr/bin/env bash
# Envia o dataset gerado, SEM alteração, para s3://<bucket>/raw/.
#
# Uso: aws-lab/scripts/02_enviar_raw.sh [diretorio_local]   (padrão aws-lab/data/escala)
#
# "sync --delete" deixa raw/ idêntica ao diretório local: se você trocar de
# volume (pequeno -> completo), os arquivos antigos não sobram misturados.
# Termina com o "aws s3 ls --summarize" pedido na evidência 3.
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_outputs

ORIGEM="${1:-${RAIZ}/aws-lab/data/escala}"
[[ -d "${ORIGEM}" ]] || { echo "diretório não encontrado: ${ORIGEM} (rode 01_gerar_dados.sh)" >&2; exit 1; }

log "enviando ${ORIGEM} -> s3://${BUCKET}/raw/"
aws s3 sync "${ORIGEM}" "s3://${BUCKET}/raw/" --delete --only-show-errors

log "conteúdo de s3://${BUCKET}/raw/"
aws s3 ls "s3://${BUCKET}/raw/" --recursive --human-readable --summarize
