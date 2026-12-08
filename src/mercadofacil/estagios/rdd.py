"""Estágio `rdd`: receita por usuário com a API de baixo nível do Spark (RDD).

Transformações e ações explícitas:
`textFile → filter → map(json) → filter(purchase) → map((user, centavos))
→ reduceByKey(+) → sortByKey` e a ação `collect`.
A soma é feita em centavos inteiros para evitar erro de ponto flutuante.
"""
from __future__ import annotations

import json
from decimal import ROUND_HALF_UP, Decimal
from operator import add
from pathlib import Path

from mercadofacil.comum import escrever_csv, formatar_centavos, obter_spark, resolver_arquivo


def _para_par_usuario_centavos(evento: dict) -> tuple[int, int]:
    centavos = int((Decimal(str(evento["price"])) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    return int(evento["user_id"]), centavos


def receita_por_usuario(caminho: Path) -> list[tuple[int, int]]:
    """Devolve [(user_id, receita_em_centavos)] ordenado por user_id."""
    sc = obter_spark().sparkContext
    linhas = sc.textFile(str(caminho))
    receita = (
        linhas.filter(lambda linha: linha.strip() != "")
        .map(json.loads)
        .filter(lambda e: e.get("event_type") == "purchase" and e.get("price") is not None)
        .map(_para_par_usuario_centavos)
        .reduceByKey(add)
        .sortByKey(ascending=True)
    )
    return receita.collect()


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "events.jsonl")
    linhas = [(user_id, formatar_centavos(c)) for user_id, c in receita_por_usuario(caminho)]
    escrever_csv(saida, ["user_id", "revenue"], linhas)
