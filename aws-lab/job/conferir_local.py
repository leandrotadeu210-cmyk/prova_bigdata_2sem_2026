"""Confere a saída da execução local do job contra os dados originais.

Checagens (pandas/pyarrow, independente do Spark):

1. ``gold/receita_por_categoria`` == soma de ``price`` dos ``purchase`` de
   ``events.parquet`` (arquivo ORIGINAL do gerador, sem os sujos) por
   ``category``, calculada aqui em ``Decimal`` - a mesma regra do estágio sql;
2. rejeitados por motivo na quarentena == motivos esperados de
   ``sujos_esperado.json`` (o dataset do gerador é limpo, então toda rejeição
   deve vir dos arquivos ``*_sujos.jsonl``);
3. nº de eventos na silver == nº de eventos do gerador.

Sai com código 1 se alguma checagem falhar.
"""
from __future__ import annotations

import argparse
import json
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Dict, List, Optional, Sequence

import pandas as pd


def _ler_dir_parquet(caminho: Path) -> pd.DataFrame:
    return pd.read_parquet(caminho)


def receita_esperada(raw: Path) -> Dict[str, Decimal]:
    eventos = pd.read_parquet(raw / "events.parquet")
    produtos = pd.read_parquet(raw / "products.parquet")
    compras = eventos[eventos["event_type"] == "purchase"].merge(
        produtos[["product_id", "category"]], on="product_id", how="inner"
    )
    total: Dict[str, Decimal] = {}
    for cat, preco in zip(compras["category"], compras["price"]):
        # repr do float com 2 casas (como o gerador gravou) -> Decimal exato.
        total[cat] = total.get(cat, Decimal("0")) + Decimal(f"{preco:.2f}")
    return {c: v.quantize(Decimal("0.01"), ROUND_HALF_UP) for c, v in sorted(total.items())}


def contagem_quarentena(quarentena: Path, tabela: str) -> Dict[str, int]:
    df = _ler_dir_parquet(quarentena / tabela)
    if df.empty:
        return {}
    return {str(k): int(v) for k, v in sorted(df["motivo"].value_counts().items())}


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--silver", type=Path, required=True)
    parser.add_argument("--gold", type=Path, required=True)
    parser.add_argument("--quarentena", type=Path, required=True)
    parser.add_argument("--esperado", type=Path, required=True)
    args = parser.parse_args(argv)
    falhas: List[str] = []

    # 1. receita por categoria
    esperada = receita_esperada(args.raw)
    gold = _ler_dir_parquet(args.gold / "receita_por_categoria").sort_values("category")
    obtida = {str(c): Decimal(str(v)) for c, v in zip(gold["category"], gold["revenue"])}
    print("[conferir] receita_por_categoria (gold do job | esperado pandas/Decimal):")
    for cat in sorted(set(esperada) | set(obtida)):
        ok = esperada.get(cat) == obtida.get(cat)
        print(f"  {cat:<12} {obtida.get(cat)!s:>14} | {esperada.get(cat)!s:>14} {'OK' if ok else 'DIFERENTE'}")
        if not ok:
            falhas.append(f"receita {cat}")

    # 2. quarentena
    esperado = json.loads(args.esperado.read_text(encoding="utf-8"))
    for tabela in ("eventos", "reviews"):
        obtido = contagem_quarentena(args.quarentena, tabela)
        print(f"[conferir] quarentena/{tabela}: {obtido}")
        if obtido != esperado[tabela]:
            print(f"  esperado: {esperado[tabela]}")
            falhas.append(f"quarentena {tabela}")
    for tabela in ("produtos", "features"):
        print(f"[conferir] quarentena/{tabela}: {contagem_quarentena(args.quarentena, tabela)}")

    # 3. volume da silver
    n_gerador = len(pd.read_parquet(args.raw / "events.parquet", columns=["event_id"]))
    n_silver = len(_ler_dir_parquet(args.silver / "eventos"))
    print(f"[conferir] eventos: gerador={n_gerador} silver={n_silver}")
    if n_gerador != n_silver:
        falhas.append("volume silver")

    for nome in ("funil_por_categoria", "receita_diaria"):
        df = _ler_dir_parquet(args.gold / nome)
        print(f"[conferir] gold/{nome}: {len(df)} linhas")
        print(df.head(5).to_string(index=False))

    if falhas:
        print(f"[conferir] FALHOU: {falhas}")
        return 1
    print("[conferir] todas as checagens passaram")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
