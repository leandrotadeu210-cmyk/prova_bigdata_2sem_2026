"""Estágio `viz`: dataset do dashboard com a participação de cada categoria.

`pct_share = revenue / soma das revenue do arquivo × 100`, com 2 casas.
"""
from __future__ import annotations

from pathlib import Path

from mercadofacil.comum import escrever_csv, formatar_2casas, ler_csv, resolver_arquivo


def montar_dashboard(linhas: list[dict[str, str]]) -> list[tuple[str, str, int, str]]:
    """Devolve [(category, revenue, rank, pct_share)] ordenado por rank."""
    total = sum(float(linha["revenue"]) for linha in linhas)
    resultado = []
    for linha in sorted(linhas, key=lambda linha: int(linha["rank"])):
        receita = float(linha["revenue"])
        participacao = receita / total * 100 if total else 0.0
        resultado.append(
            (linha["category"], formatar_2casas(receita), int(linha["rank"]), formatar_2casas(participacao))
        )
    return resultado


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "top_categories.csv")
    escrever_csv(
        saida, ["category", "revenue", "rank", "pct_share"], montar_dashboard(ler_csv(caminho))
    )
