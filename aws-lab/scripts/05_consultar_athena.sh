#!/usr/bin/env bash
# Consulta as tabelas gold no Athena (evidência 5).
#
# Uso: aws-lab/scripts/05_consultar_athena.sh
#
# As tabelas foram criadas pelo crawler (04_rodar_crawler.sh) com o nome da
# pasta: receita_por_categoria, funil_por_categoria, receita_diaria.
source "$(dirname "${BASH_SOURCE[0]}")/comum.sh"
carregar_outputs

log "receita por categoria (mesma regra do estágio sql)"
athena_sql "SELECT category, CAST(revenue AS DECIMAL(18,2)) AS revenue, qtd_compras
            FROM receita_por_categoria ORDER BY category"
athena_resultado "${ATHENA_ULTIMA_ID}"

log "funil por categoria"
athena_sql "SELECT category, views, carrinhos, compras, taxa_view_carrinho_pct, taxa_view_compra_pct
            FROM funil_por_categoria ORDER BY category"
athena_resultado "${ATHENA_ULTIMA_ID}"

log "receita diária: 5 dias de maior receita"
athena_sql "SELECT event_date, revenue, qtd_compras
            FROM receita_diaria ORDER BY revenue DESC, event_date LIMIT 5"
athena_resultado "${ATHENA_ULTIMA_ID}"
