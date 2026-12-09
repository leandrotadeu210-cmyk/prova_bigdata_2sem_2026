"""Gera registros sujos, em arquivos SEPARADOS, para exercitar a quarentena.

Os arquivos do gerador (events.jsonl, reviews.jsonl, ...) não são alterados:
este script só ACRESCENTA ``events_sujos.jsonl`` e ``reviews_sujos.jsonl`` no
mesmo diretório raw (o job lê ``events*.jsonl`` e ``reviews*.jsonl``) e grava
um JSON com a contagem esperada de rejeitados por motivo, usada por
``conferir_local.py``.

Uso (a partir da raiz do repositório)::

    python aws-lab/job/gerar_sujos.py --raw aws-lab/data/local/raw \\
        --esperado aws-lab/data/local/sujos_esperado.json
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import pandas as pd


def _ler_jsonl(caminho: Path, limite: int) -> List[dict]:
    linhas: List[dict] = []
    with caminho.open(encoding="utf-8") as fh:
        for linha in fh:
            linhas.append(json.loads(linha))
            if len(linhas) >= limite:
                break
    return linhas


def eventos_sujos(base: List[dict], preco_catalogo: Dict[int, float]) -> List[Tuple[object, str]]:
    """Devolve pares (registro ou linha crua, motivo esperado)."""
    e0, e1, e2 = base[0], base[1], base[2]
    novo = {k: v for k, v in e2.items()}

    def variante(i: int, **mudancas: object) -> dict:
        reg = dict(novo)
        reg["event_id"] = f"evt-sujo-{i:04d}"
        reg.update(mudancas)
        return reg

    # Produto barato para o teste de preço divergente (5x o catálogo < teto).
    pid_barato = min(preco_catalogo, key=preco_catalogo.get)
    preco_divergente = round(preco_catalogo[pid_barato] * 5, 2)

    return [
        (dict(e0), "duplicado"),  # cópia exata
        ({**e1, "ts": e1["ts"] + 3600, "price": e1["price"] + 1}, "duplicado"),  # cópia posterior
        (variante(1, event_type="click"), "event_type_invalido"),
        (variante(2, event_type=None), "event_type_invalido"),
        (variante(3, event_type="PURCHASE"), "event_type_invalido"),
        (variante(4, price=None), "preco_invalido"),
        (variante(5, price=-5.0), "preco_invalido"),
        (variante(6, price=0), "preco_invalido"),
        (variante(7, price="abc"), "preco_invalido"),
        (variante(8, price=99999.99), "preco_invalido"),
        (variante(9, ts=None), "ts_invalido"),
        (variante(10, ts=novo["ts"] * 1000), "ts_invalido"),  # milissegundos
        (variante(11, ts="ontem"), "ts_invalido"),
        (variante(12, ts=0), "ts_invalido"),
        (variante(13, product_id=999_999_999), "produto_inexistente"),
        (variante(14, product_id=None), "product_id_invalido"),
        (variante(15, user_id="abc"), "user_id_invalido"),
        ({**novo, "event_id": None}, "event_id_nulo"),
        (variante(16, product_id=pid_barato, price=preco_divergente), "preco_divergente_catalogo"),
        ('{"event_id": "evt-sujo-quebrado", "price": ', "json_malformado"),
    ]


def reviews_sujos(base: List[dict]) -> List[Tuple[dict, str]]:
    r0, r1 = base[0], base[1]

    def variante(i: int, **mudancas: object) -> dict:
        reg = dict(r1)
        reg["review_id"] = f"rev-sujo-{i:04d}"
        reg.update(mudancas)
        return reg

    return [
        (dict(r0), "duplicado"),
        (variante(1, rating=7), "rating_invalido"),
        (variante(2, rating=0), "rating_invalido"),
        (variante(3, rating=None), "rating_invalido"),
        (variante(4, text=None), "texto_nulo"),
        (variante(5, text="   "), "texto_nulo"),
        (variante(6, product_id=999_999_999), "produto_inexistente"),
        ({**r1, "review_id": None}, "review_id_nulo"),
    ]


def _gravar(caminho: Path, registros: Sequence[Tuple[object, str]]) -> None:
    with caminho.open("w", encoding="utf-8", newline="\n") as fh:
        for reg, _ in registros:
            fh.write(reg if isinstance(reg, str) else json.dumps(reg, ensure_ascii=False))
            fh.write("\n")


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--esperado", type=Path, required=True)
    args = parser.parse_args(argv)

    produtos = pd.read_parquet(args.raw / "products.parquet")
    preco_catalogo = dict(zip(produtos["product_id"].astype(int), produtos["price"].astype(float)))

    ev = eventos_sujos(_ler_jsonl(args.raw / "events.jsonl", 3), preco_catalogo)
    rv = reviews_sujos(_ler_jsonl(args.raw / "reviews.jsonl", 2))
    _gravar(args.raw / "events_sujos.jsonl", ev)
    _gravar(args.raw / "reviews_sujos.jsonl", rv)

    esperado = {
        "eventos": dict(sorted(Counter(m for _, m in ev).items())),
        "reviews": dict(sorted(Counter(m for _, m in rv).items())),
    }
    args.esperado.parent.mkdir(parents=True, exist_ok=True)
    args.esperado.write_text(json.dumps(esperado, indent=2, sort_keys=True), encoding="utf-8")
    print(f"[gerar_sujos] eventos sujos={len(ev)} reviews sujos={len(rv)} -> {args.raw}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
