"""Estágio `dw`: ranking das 5 categorias de maior receita.

Ordena por receita decrescente e, no empate, por categoria crescente;
`rank` começa em 1. A receita é comparada como `Decimal` (exata).
"""
from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from mercadofacil.comum import escrever_csv, ler_csv, resolver_arquivo

TOP_N = 5


def ranquear(linhas: list[dict[str, str]], top_n: int = TOP_N) -> list[tuple[str, str, int]]:
    """Devolve [(category, revenue, rank)] das `top_n` maiores receitas."""
    receitas = [(linha["category"], Decimal(linha["revenue"])) for linha in linhas]
    receitas.sort(key=lambda item: (-item[1], item[0]))
    return [
        (categoria, f"{receita:.2f}", posicao)
        for posicao, (categoria, receita) in enumerate(receitas[:top_n], start=1)
    ]


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "revenue_by_category.csv")
    escrever_csv(saida, ["category", "revenue", "rank"], ranquear(ler_csv(caminho)))
