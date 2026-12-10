#!/usr/bin/env bash
# Funções e variáveis comuns aos scripts de aws-lab/scripts/.
# Uso: "source" no início de cada script (não executar diretamente).
#
# Lê os nomes dos recursos dos outputs do Terraform (aws-lab/infra), então
# exige "terraform apply" já feito. Credenciais: as da sessão do Learner Lab,
# exportadas no ambiente ou em ~/.aws/credentials (nunca no repositório).
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# Git Bash no Windows: terraform.exe e aws.exe não entendem "/c/Users/...";
# converte para "C:/Users/...", que o bash e os programas do Windows aceitam.
if command -v cygpath >/dev/null 2>&1; then
    RAIZ="$(cygpath -m "${RAIZ}")"
fi
INFRA="${RAIZ}/aws-lab/infra"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_PAGER=""
# Git Bash no Windows: não converter argumentos que começam com "/".
export MSYS_NO_PATHCONV=1

TF="${TERRAFORM:-terraform}"

tf_output() {
    "${TF}" -chdir="${INFRA}" output -raw "$1"
}

carregar_outputs() {
    BUCKET="$(tf_output bucket_name)"
    JOB="$(tf_output glue_job_name)"
    CRAWLER="$(tf_output glue_crawler_name)"
    DB="$(tf_output glue_database)"
    ATHENA_OUT="$(tf_output athena_output)"
    export BUCKET JOB CRAWLER DB ATHENA_OUT
}

log() {
    # Timestamp em UTC em toda linha: serve de "data e hora visíveis" nos prints.
    echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*"
}

# athena_sql "<SQL>" -> executa, espera e deixa o id em ATHENA_ULTIMA_ID.
# Imprime estado, bytes escaneados e tempos (motor e total).
athena_sql() {
    local sql="$1" id estado
    id="$(aws athena start-query-execution \
        --work-group primary \
        --query-string "${sql}" \
        --query-execution-context "Database=${DB}" \
        --result-configuration "OutputLocation=${ATHENA_OUT}" \
        --query QueryExecutionId --output text)"
    while true; do
        estado="$(aws athena get-query-execution --query-execution-id "${id}" \
            --query QueryExecution.Status.State --output text)"
        case "${estado}" in
            QUEUED | RUNNING) sleep 2 ;;
            *) break ;;
        esac
    done
    ATHENA_ULTIMA_ID="${id}"
    local stats
    stats="$(aws athena get-query-execution --query-execution-id "${id}" \
        --query 'QueryExecution.Statistics.[DataScannedInBytes,EngineExecutionTimeInMillis,TotalExecutionTimeInMillis]' \
        --output text)"
    log "athena id=${id} estado=${estado} bytes_escaneados/motor_ms/total_ms=${stats}"
    if [[ "${estado}" != "SUCCEEDED" ]]; then
        aws athena get-query-execution --query-execution-id "${id}" \
            --query QueryExecution.Status.StateChangeReason --output text >&2
        return 1
    fi
}

# athena_resultado <id> -> imprime as linhas do resultado (separadas por tab).
athena_resultado() {
    aws athena get-query-results --query-execution-id "$1" \
        --query 'ResultSet.Rows[*].Data[*].VarCharValue' --output text
}
