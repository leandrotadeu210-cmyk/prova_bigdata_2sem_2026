#!/usr/bin/env bash
# Roda o crawler da gold, espera terminar e lista as tabelas catalogadas.
#
# Uso: aws-lab/scripts/04_rodar_crawler.sh
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_outputs

log "iniciando crawler ${CRAWLER}"
aws glue start-crawler --name "${CRAWLER}"

# O crawler passa por RUNNING -> STOPPING -> READY.
sleep 10
while true; do
    ESTADO="$(aws glue get-crawler --name "${CRAWLER}" --query Crawler.State --output text)"
    log "estado=${ESTADO}"
    [[ "${ESTADO}" == "READY" ]] && break
    sleep 15
done

STATUS="$(aws glue get-crawler --name "${CRAWLER}" --query Crawler.LastCrawl.Status --output text)"
log "última execução: ${STATUS}"
[[ "${STATUS}" == "SUCCEEDED" ]] || { aws glue get-crawler --name "${CRAWLER}" --query Crawler.LastCrawl.ErrorMessage --output text >&2; exit 1; }

log "tabelas em ${DB}:"
aws glue get-tables --database-name "${DB}" \
    --query 'TableList[*].{tabela:Name,local:StorageDescriptor.Location,classificacao:Parameters.classification}' \
    --output table
