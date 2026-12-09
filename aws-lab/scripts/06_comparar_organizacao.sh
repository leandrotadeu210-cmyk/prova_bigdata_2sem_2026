#!/usr/bin/env bash
# Comparativo de organização física da MESMA tabela (eventos da silver) no Athena.
#
# Três versões com o mesmo conteúdo:
#   A) eventos_json           - JSON (texto), sem partição          (CTAS)
#   B) eventos_parquet_plano  - Parquet/Snappy, sem partição         (CTAS)
#   C) eventos_silver         - Parquet/Snappy particionado ano/mes  (saída do job)
# A comparação principal pedida é A x C; B separa o efeito do formato colunar
# do efeito do particionamento.
#
# Para cada versão roda as MESMAS duas consultas e imprime bytes escaneados e
# tempo (motor e total), que vão para a tabela da seção 3 de aws-lab/nuvem.md:
#   Q1 - receita de compras de um mês (filtro em ano/mes: poda de partição)
#   Q2 - contagem e receita por event_type na tabela inteira (sem filtro)
#
# Uso: aws-lab/scripts/06_comparar_organizacao.sh [ano] [mes] [repeticoes]
#      (padrão 2024 3 3; com volume pequeno os dados cobrem poucas semanas
#       de 2024-01 - use 2024 1)
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_outputs

ANO="${1:-2024}"
MES="${2:-3}"
REPETICOES="${3:-3}"
BASE="s3://${BUCKET}/comparacao"

log "registrando a silver de eventos (Parquet particionado) como eventos_silver"
athena_sql "DROP TABLE IF EXISTS eventos_silver"
athena_sql "CREATE EXTERNAL TABLE eventos_silver (
    event_id string, user_id bigint, product_id bigint, event_type string,
    price decimal(12,2), ts bigint, event_date date)
  PARTITIONED BY (ano int, mes int)
  STORED AS PARQUET
  LOCATION 's3://${BUCKET}/silver/eventos/'
  TBLPROPERTIES (
    'projection.enabled'='true',
    'projection.ano.type'='integer', 'projection.ano.range'='2020,2099',
    'projection.mes.type'='integer', 'projection.mes.range'='1,12',
    'storage.location.template'='s3://${BUCKET}/silver/eventos/ano=\${ano}/mes=\${mes}/')"

for tabela in eventos_json eventos_parquet_plano; do
    athena_sql "DROP TABLE IF EXISTS ${tabela}"
    aws s3 rm "${BASE}/${tabela}/" --recursive --only-show-errors
done

log "CTAS A: JSON sem partição"
athena_sql "CREATE TABLE eventos_json
  WITH (format='JSON', external_location='${BASE}/eventos_json/')
  AS SELECT * FROM eventos_silver"

log "CTAS B: Parquet sem partição"
athena_sql "CREATE TABLE eventos_parquet_plano
  WITH (format='PARQUET', write_compression='SNAPPY', external_location='${BASE}/eventos_parquet_plano/')
  AS SELECT * FROM eventos_silver"

log "tamanho em disco de cada organização"
aws s3 ls "${BASE}/eventos_json/" --recursive --summarize --human-readable | tail -2
aws s3 ls "${BASE}/eventos_parquet_plano/" --recursive --summarize --human-readable | tail -2
aws s3 ls "s3://${BUCKET}/silver/eventos/" --recursive --summarize --human-readable | tail -2

for tabela in eventos_json eventos_parquet_plano eventos_silver; do
    for i in $(seq 1 "${REPETICOES}"); do
        log "Q1 ${tabela} (execução ${i}): receita de ${ANO}-${MES}"
        athena_sql "SELECT SUM(price) AS receita, COUNT(*) AS compras FROM ${tabela}
                    WHERE event_type = 'purchase' AND ano = ${ANO} AND mes = ${MES}"
        athena_resultado "${ATHENA_ULTIMA_ID}"
        log "Q2 ${tabela} (execução ${i}): por event_type, tabela inteira"
        athena_sql "SELECT event_type, COUNT(*) AS qtd, SUM(price) AS receita
                    FROM ${tabela} GROUP BY event_type ORDER BY event_type"
        athena_resultado "${ATHENA_ULTIMA_ID}"
    done
done
log "copie bytes escaneados e tempos para a seção 3 de aws-lab/nuvem.md"
