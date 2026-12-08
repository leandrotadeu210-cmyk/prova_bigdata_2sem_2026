"""Estágio `nlp`: sentimento das reviews por léxico.

Tokens = `text.split()`. Conta tokens positivos e negativos do léxico do
enunciado: mais positivos → `pos`, mais negativos → `neg`, empate → `neu`.
"""
from __future__ import annotations

from pathlib import Path

from mercadofacil.comum import escrever_csv, ler_jsonl, resolver_arquivo

POSITIVOS: frozenset[str] = frozenset(
    "excelente adorei recomendo otima rapida satisfeito perfeito funcionou "
    "bem gostei muito bastante super qualidade".split()
)
NEGATIVOS: frozenset[str] = frozenset(
    "pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split()
)


def classificar(texto: str) -> tuple[int, str]:
    """Devolve (quantidade de tokens, sentimento) de um texto."""
    tokens = texto.split()
    positivos = sum(1 for t in tokens if t in POSITIVOS)
    negativos = sum(1 for t in tokens if t in NEGATIVOS)
    if positivos > negativos:
        sentimento = "pos"
    elif negativos > positivos:
        sentimento = "neg"
    else:
        sentimento = "neu"
    return len(tokens), sentimento


def analisar(reviews: list[dict]) -> list[tuple[str, int, str]]:
    """Classifica as reviews e ordena por review_id."""
    resultado = []
    for review in reviews:
        tokens, sentimento = classificar(str(review.get("text") or ""))
        resultado.append((str(review["review_id"]), tokens, sentimento))
    resultado.sort(key=lambda linha: linha[0])
    return resultado


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "reviews.jsonl")
    escrever_csv(saida, ["review_id", "tokens", "sentiment"], analisar(ler_jsonl(caminho)))
