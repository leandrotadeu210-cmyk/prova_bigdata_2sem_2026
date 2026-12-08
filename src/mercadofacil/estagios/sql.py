"""Estágio `sql`: receita por categoria com Spark SQL sobre DataFrames.

Os dois Parquet viram *views* temporárias e a agregação é expressa em SQL.
O preço é somado como `DECIMAL(18,2)`: soma exata, sem erro de ponto flutuante.
"""
from __future__ import annotations

from pathlib import Path

from mercadofacil.comum import escrever_csv, formatar_2casas, obter_spark

CONSULTA = """
SELECT p.category                              AS category,
       SUM(CAST(e.price AS DECIMAL(18, 2)))    AS revenue
FROM events e
JOIN products p
  ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category
ORDER BY category
"""


def receita_por_categoria(diretorio: Path) -> list[tuple[str, str]]:
    """Executa a consulta e devolve [(category, revenue com 2 casas)]."""
    eventos = diretorio / "events.parquet"
    produtos = diretorio / "products.parquet"
    for arquivo in (eventos, produtos):
        if not arquivo.exists():
            raise FileNotFoundError(f"arquivo obrigatório ausente: {arquivo}")

    spark = obter_spark()
    spark.read.parquet(str(eventos)).createOrReplaceTempView("events")
    spark.read.parquet(str(produtos)).createOrReplaceTempView("products")
    linhas = spark.sql(CONSULTA).collect()
    return [(linha["category"], formatar_2casas(linha["revenue"])) for linha in linhas]


def executar(entrada: Path, saida: Path) -> None:
    if not entrada.is_dir():
        raise NotADirectoryError(f"o estágio sql espera um diretório: {entrada}")
    escrever_csv(saida, ["category", "revenue"], receita_por_categoria(entrada))
