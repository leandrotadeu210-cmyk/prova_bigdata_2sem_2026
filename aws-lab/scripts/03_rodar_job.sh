#!/usr/bin/env bash
# Inicia o job Glue e espera o estado final (SUCCEEDED / FAILED / TIMEOUT ...).
#
# Uso: aws-lab/scripts/03_rodar_job.sh
#
# Os caminhos raw/silver/gold/quarentena já estão nos argumentos padrão do job
# (definidos no Terraform). Sai com código 1 se o job não terminar em SUCCEEDED.
# As contagens (lidos/aceitos/rejeitados por motivo) ficam no CloudWatch Logs,
# grupo /aws-glue/jobs/output, nas linhas "CONTAGEM" e "RESUMO".
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_outputs

INTERVALO="${INTERVALO:-30}"

log "iniciando job ${JOB}"
RUN_ID="$(aws glue start-job-run --job-name "${JOB}" --query JobRunId --output text)"
log "JobRunId=${RUN_ID}"

while true; do
    ESTADO="$(aws glue get-job-run --job-name "${JOB}" --run-id "${RUN_ID}" \
        --query JobRun.JobRunState --output text)"
    log "estado=${ESTADO}"
    case "${ESTADO}" in
        STARTING | RUNNING | STOPPING | WAITING) sleep "${INTERVALO}" ;;
        *) break ;;
    esac
done

aws glue get-job-run --job-name "${JOB}" --run-id "${RUN_ID}" \
    --query 'JobRun.{estado:JobRunState,inicio:StartedOn,fim:CompletedOn,segundos:ExecutionTime,workers:NumberOfWorkers,tipo:WorkerType,versao:GlueVersion,erro:ErrorMessage}' \
    --output table

if [[ "${ESTADO}" != "SUCCEEDED" ]]; then
    log "job terminou em ${ESTADO}; veja o log em /aws-glue/jobs/error (run ${RUN_ID})" >&2
    exit 1
fi

log "contagens registradas pelo job:"
aws logs filter-log-events --log-group-name /aws-glue/jobs/output \
    --log-stream-names "${RUN_ID}" --filter-pattern '"CONTAGEM"' \
    --query 'events[*].message' --output text 2>/dev/null || \
    log "(não foi possível ler o CloudWatch Logs; consulte pelo console)"

log "saídas no S3:"
aws s3 ls "s3://${BUCKET}/gold/" --recursive --human-readable --summarize
aws s3 ls "s3://${BUCKET}/quarentena/" --recursive --human-readable --summarize
