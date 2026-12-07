"""
Gerador_Dados — Prova Final de Big Data (fonte única de verdade dos dados)
==========================================================================

Script determinístico que gera as três coleções do cenário MercadoFacil
(``events``, ``products``, ``reviews``) a partir de uma ``seed`` fixa e de um
``volume`` parametrizável. É a MESMA lógica e o MESMO schema para a
``Amostra_Local`` (modo ``amostra``, dezenas de linhas) e para o
``Dataset_Escala`` (modo ``escala``, ordem de GB), parametrizados apenas por
``seed`` e ``volume`` — garantindo a coerência amostra ↔ escala.

O gerador emite os arquivos da amostra (``titles.txt``, ``events.jsonl``,
``events.parquet``, ``products.json``, ``products.parquet``, ``reviews.jsonl``,
``features.parquet``).

Interface_Execucao (CLI)
------------------------
    python gerar_dados.py --modo {amostra,escala} --seed <int> --saida <path>
                          [--volume <int>] [--formatos ...]

- ``--modo``    : ``amostra`` (volume pequeno padrão) ou ``escala`` (volume grande padrão).
- ``--seed``    : semente inteira fixa; mesma seed + mesmo volume => saída idêntica.
- ``--saida``   : diretório de saída onde os artefatos são materializados.
- ``--volume``  : nº base de linhas de ``events`` (parametrizável). Se omitido,
                  usa o padrão do modo.
- ``--formatos``: subconjunto de artefatos a materializar (padrão: todos).

Determinismo
------------------------------------
- Toda aleatoriedade vem de ``random.Random(seed)`` instanciado localmente
  (nunca o ``random`` global, nunca entropia do SO).
- ``ts`` deriva de uma SEQUÊNCIA determinística (base fixa + índice), nunca do
  relógio real.
- Conjuntos de ``category``/``brand``/``event_type`` e vocabulários de título e
  de review são FIXOS (constantes do módulo).
- Ordenação estável por chave primária e particionamento fixo antes de gravar.
- Escrita de Parquet/JSON via pandas/pyarrow com parâmetros fixos (sem índice,
  sem metadados variáveis), produzindo saída byte-a-byte reprodutível.



"""
from __future__ import annotations

import argparse
import json
import random
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Sequence

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Conjuntos e vocabulários FIXOS (domínio fechado)
# ---------------------------------------------------------------------------

#: Tipos de evento válidos (conjunto fixo). Ordem define a distribuição.
EVENT_TYPES: Sequence[str] = ("view", "add_to_cart", "purchase")

#: Pesos relativos de cada tipo de evento (funil de conversão).
#: Determinísticos: o sorteio usa estes pesos com a seed fixa.
EVENT_TYPE_WEIGHTS: Sequence[int] = (6, 3, 1)

#: Categorias de produto (conjunto fixo).
CATEGORIES: Sequence[str] = (
    "eletronicos",
    "livros",
    "casa",
    "esporte",
    "moda",
)

#: Marcas (conjunto fixo).
BRANDS: Sequence[str] = (
    "acme",
    "globex",
    "initech",
    "umbrella",
    "soylent",
)

#: Vocabulário controlado para compor títulos de produto.
#: ``titles.txt`` é derivado desta coluna (uma linha por título de produto).
TITLE_ADJ: Sequence[str] = ("super", "mega", "ultra", "basico", "premium")
TITLE_NOUN: Sequence[str] = (
    "fone",
    "livro",
    "panela",
    "tenis",
    "camiseta",
    "monitor",
    "mochila",
    "cadeira",
)

#: Vocabulário controlado de reviews.
REVIEW_VOCAB: Sequence[tuple] = (
    ("produto excelente adorei recomendo muito", "pos"),
    ("otima qualidade entrega rapida satisfeito", "pos"),
    ("perfeito funcionou super bem gostei bastante", "pos"),
    ("pessimo quebrou rapido nao recomendo", "neg"),
    ("ruim veio defeito atendimento horrivel", "neg"),
    ("decepcionado produto fraco perda de dinheiro", "neg"),
    ("produto ok dentro do esperado nada demais", "neu"),
    ("razoavel cumpre o basico sem surpresas", "neu"),
    ("mediano poderia ser melhor mas serve", "neu"),
)

#: Faixa fixa de usuários (determinística, independe de volume).
USER_BASE = 1000
USER_SPAN = 50  # user_id ∈ [1000, 1049]

#: Base de produtos (nº de produtos escala com o volume de eventos).
PRODUCT_BASE = 2000

#: Base temporal determinística para ``ts`` (epoch seconds).
#: 2024-01-01T00:00:00Z = 1704067200; incremento fixo por índice.
TS_BASE = 1_704_067_200
TS_STEP = 60  # 1 evento a cada 60s (sequência determinística, não relógio)

#: Volumes padrão por modo (nº de linhas de ``events``).
VOLUME_AMOSTRA = 60
VOLUME_ESCALA = 5_000_000

#: Nomes de artefato que o gerador sabe materializar.
FORMATOS_PADRAO: Sequence[str] = (
    "titles.txt",
    "events.jsonl",
    "events.parquet",
    "products.json",
    "products.parquet",
    "reviews.jsonl",
    "features.parquet",
)


# ---------------------------------------------------------------------------
# Núcleo determinístico de geração
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Dataset:
    """Agrega as três coleções geradas, já ordenadas de forma estável."""

    events: List[dict]
    products: List[dict]
    reviews: List[dict]


def _num_produtos(volume: int) -> int:
    """Deriva o nº de produtos a partir do volume de eventos (determinístico)."""
    return max(len(CATEGORIES), min(volume, max(10, volume // 20)))


def _num_reviews(volume: int) -> int:
    """Deriva o nº de reviews a partir do volume (determinístico)."""
    return max(len(REVIEW_VOCAB), max(10, volume // 4))


def _montar_produtos(rnd: random.Random, n_produtos: int) -> List[dict]:
    """Gera a coleção ``products`` com schema fixo.

    product_id(int PK), category(str fixo), brand(str fixo), price(double),
    title(str de vocabulário controlado).
    """
    produtos: List[dict] = []
    for i in range(n_produtos):
        product_id = PRODUCT_BASE + i
        category = CATEGORIES[rnd.randrange(len(CATEGORIES))]
        brand = BRANDS[rnd.randrange(len(BRANDS))]
        # Preço determinístico em faixa fixa, 2 casas decimais.
        price = round(rnd.uniform(10.0, 500.0), 2)
        adj = TITLE_ADJ[rnd.randrange(len(TITLE_ADJ))]
        noun = TITLE_NOUN[rnd.randrange(len(TITLE_NOUN))]
        title = f"{adj} {noun} {brand}"
        produtos.append(
            {
                "product_id": int(product_id),
                "category": category,
                "brand": brand,
                "price": float(price),
                "title": title,
            }
        )
    # Ordenação estável por PK.
    produtos.sort(key=lambda p: p["product_id"])
    return produtos


def _montar_events(
    rnd: random.Random, volume: int, produtos: List[dict]
) -> List[dict]:
    """Gera a coleção ``events`` com schema fixo.

    event_id(str), user_id(int), product_id(int FK), event_type(str),
    price(double), ts(long epoch seconds — sequência determinística).
    """
    product_ids = [p["product_id"] for p in produtos]
    preco_por_produto: Dict[int, float] = {p["product_id"]: p["price"] for p in produtos}
    events: List[dict] = []
    for i in range(volume):
        # event_id determinístico por índice (zero-padded para ordenação estável).
        event_id = f"evt-{i:012d}"
        user_id = USER_BASE + rnd.randrange(USER_SPAN)
        product_id = product_ids[rnd.randrange(len(product_ids))]
        event_type = rnd.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS, k=1)[0]
        # Preço do evento = preço de catálogo com pequena variação determinística.
        base = preco_por_produto[product_id]
        price = round(base * rnd.uniform(0.9, 1.1), 2)
        # ts vem de sequência determinística (base fixa + índice), nunca do relógio.
        ts = TS_BASE + i * TS_STEP
        events.append(
            {
                "event_id": event_id,
                "user_id": int(user_id),
                "product_id": int(product_id),
                "event_type": event_type,
                "price": float(price),
                "ts": int(ts),
            }
        )
    # Ordenação estável por event_id (já é a ordem de geração, mas explicitamos).
    events.sort(key=lambda e: e["event_id"])
    return events


def _montar_reviews(
    rnd: random.Random, n_reviews: int, produtos: List[dict]
) -> List[dict]:
    """Gera a coleção ``reviews`` com schema fixo.

    review_id(str PK), product_id(int FK), rating(int 1-5),
    text(str de vocabulário fixo).
    """
    product_ids = [p["product_id"] for p in produtos]
    reviews: List[dict] = []
    for i in range(n_reviews):
        review_id = f"rev-{i:012d}"
        product_id = product_ids[rnd.randrange(len(product_ids))]
        text, sentimento = REVIEW_VOCAB[rnd.randrange(len(REVIEW_VOCAB))]
        # rating coerente com o sentimento (determinístico dentro da faixa).
        if sentimento == "pos":
            rating = rnd.randint(4, 5)
        elif sentimento == "neg":
            rating = rnd.randint(1, 2)
        else:
            rating = 3
        reviews.append(
            {
                "review_id": review_id,
                "product_id": int(product_id),
                "rating": int(rating),
                "text": text,
            }
        )
    reviews.sort(key=lambda r: r["review_id"])
    return reviews


def gerar_dataset(seed: int, volume: int) -> Dataset:
    """Gera o ``Dataset`` completo de forma 100% determinística.

    Mesma ``seed`` + mesmo ``volume`` => mesmas três coleções (schema, nº de
    linhas, ordenação estável e valores).

    A ordem de consumo do RNG é fixa (produtos → events → reviews), garantindo
    reprodutibilidade da sequência pseudo-aleatória.
    """
    if volume < 1:
        raise ValueError("volume deve ser >= 1")
    rnd = random.Random(seed)
    n_produtos = _num_produtos(volume)
    n_reviews = _num_reviews(volume)
    produtos = _montar_produtos(rnd, n_produtos)
    events = _montar_events(rnd, volume, produtos)
    reviews = _montar_reviews(rnd, n_reviews, produtos)
    return Dataset(events=events, products=produtos, reviews=reviews)


# ---------------------------------------------------------------------------
# Derivação de features para ML (features.parquet)
# ---------------------------------------------------------------------------


def derivar_features(ds: Dataset) -> List[dict]:
    """Deriva ``features.parquet`` (features numéricas + label ``converteu``).

    Determinístico: um registro por evento, com features derivadas dos campos
    do evento/produto e label binário ``converteu`` = 1 se ``purchase``.
    Ordenado de forma estável por ``event_id``.
    """
    preco_catalogo: Dict[int, float] = {p["product_id"]: p["price"] for p in ds.products}
    tipo_idx = {t: i for i, t in enumerate(EVENT_TYPES)}
    features: List[dict] = []
    for e in ds.events:
        base = preco_catalogo.get(e["product_id"], e["price"])
        features.append(
            {
                "event_id": e["event_id"],
                "price": float(e["price"]),
                "price_ratio": round(float(e["price"]) / base, 4) if base else 0.0,
                "event_type_idx": int(tipo_idx[e["event_type"]]),
                "user_bucket": int(e["user_id"] % 10),
                "converteu": int(1 if e["event_type"] == "purchase" else 0),
            }
        )
    features.sort(key=lambda f: f["event_id"])
    return features


# ---------------------------------------------------------------------------
# Materialização dos artefatos (escrita byte-a-byte reprodutível)
# ---------------------------------------------------------------------------


def _escrever_parquet(linhas: List[dict], caminho: Path, colunas: Sequence[str]) -> None:
    """Grava Parquet com schema/ordem de colunas fixos e sem índice.

    Usa pyarrow diretamente com ``preserve_index=False`` e compressão fixa
    para manter a saída estável entre execuções.
    """
    df = pd.DataFrame(linhas, columns=list(colunas))
    tabela = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(tabela, caminho, compression="snappy")


def _escrever_jsonl(linhas: List[dict], caminho: Path, colunas: Sequence[str]) -> None:
    """Grava JSON Lines com ordem de chaves fixa e uma linha por registro."""
    with caminho.open("w", encoding="utf-8", newline="\n") as fh:
        for linha in linhas:
            ordenada = {c: linha[c] for c in colunas}
            fh.write(json.dumps(ordenada, ensure_ascii=False, sort_keys=False))
            fh.write("\n")


def _escrever_json_array(linhas: List[dict], caminho: Path, colunas: Sequence[str]) -> None:
    """Grava array JSON indentado e estável (ordem de chaves/registros fixa)."""
    ordenadas = [{c: linha[c] for c in colunas} for linha in linhas]
    with caminho.open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(ordenadas, fh, ensure_ascii=False, indent=2, sort_keys=False)
        fh.write("\n")


def _escrever_titles(produtos: List[dict], caminho: Path) -> None:
    """Deriva ``titles.txt`` dos títulos de produto (uma linha por título)."""
    with caminho.open("w", encoding="utf-8", newline="\n") as fh:
        for p in produtos:
            fh.write(p["title"])
            fh.write("\n")


EVENTS_COLS = ("event_id", "user_id", "product_id", "event_type", "price", "ts")
PRODUCTS_COLS = ("product_id", "category", "brand", "price", "title")
REVIEWS_COLS = ("review_id", "product_id", "rating", "text")
FEATURES_COLS = ("event_id", "price", "price_ratio", "event_type_idx", "user_bucket", "converteu")


def materializar(ds: Dataset, saida: Path, formatos: Sequence[str]) -> List[Path]:
    """Materializa os artefatos solicitados no diretório ``saida``.

    Retorna a lista de caminhos escritos. Cada formato é gerado a partir das
    mesmas coleções determinísticas, garantindo coerência entre arquivos.
    """
    saida.mkdir(parents=True, exist_ok=True)
    escritos: List[Path] = []

    emissores = {
        "titles.txt": lambda c: _escrever_titles(ds.products, c),
        "events.jsonl": lambda c: _escrever_jsonl(ds.events, c, EVENTS_COLS),
        "events.parquet": lambda c: _escrever_parquet(ds.events, c, EVENTS_COLS),
        "products.json": lambda c: _escrever_json_array(ds.products, c, PRODUCTS_COLS),
        "products.parquet": lambda c: _escrever_parquet(ds.products, c, PRODUCTS_COLS),
        "reviews.jsonl": lambda c: _escrever_jsonl(ds.reviews, c, REVIEWS_COLS),
        "features.parquet": lambda c: _escrever_parquet(
            derivar_features(ds), c, FEATURES_COLS
        ),
    }

    for nome in formatos:
        if nome not in emissores:
            raise ValueError(f"formato desconhecido: {nome}")
        caminho = saida / nome
        emissores[nome](caminho)
        escritos.append(caminho)

    return escritos


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="gerar_dados.py",
        description=(
            "Gerador_Dados determinístico (fonte única de verdade da "
            "Amostra_Local e do Dataset_Escala)."
        ),
    )
    parser.add_argument(
        "--modo",
        required=True,
        choices=("amostra", "escala"),
        help="amostra (volume pequeno) ou escala (volume grande)",
    )
    parser.add_argument(
        "--seed",
        required=True,
        type=int,
        help="semente inteira fixa (mesma seed + volume => saída idêntica)",
    )
    parser.add_argument(
        "--saida",
        required=True,
        type=Path,
        help="diretório de saída dos artefatos",
    )
    parser.add_argument(
        "--volume",
        type=int,
        default=None,
        help=(
            "nº de linhas de events (parametrizável). Padrão: "
            f"{VOLUME_AMOSTRA} (amostra) / {VOLUME_ESCALA} (escala)"
        ),
    )
    parser.add_argument(
        "--formatos",
        nargs="+",
        default=list(FORMATOS_PADRAO),
        choices=list(FORMATOS_PADRAO),
        help="subconjunto de artefatos a materializar (padrão: todos)",
    )
    return parser.parse_args(argv)


def _volume_efetivo(modo: str, volume: int | None) -> int:
    if volume is not None:
        return volume
    return VOLUME_AMOSTRA if modo == "amostra" else VOLUME_ESCALA


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    volume = _volume_efetivo(args.modo, args.volume)

    ds = gerar_dataset(seed=args.seed, volume=volume)
    escritos = materializar(ds, args.saida, args.formatos)

    print(
        f"[gerar_dados] modo={args.modo} seed={args.seed} volume={volume} "
        f"saida={args.saida}"
    )
    print(
        f"[gerar_dados] events={len(ds.events)} products={len(ds.products)} "
        f"reviews={len(ds.reviews)}"
    )
    for caminho in escritos:
        print(f"[gerar_dados] escrito: {caminho}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
