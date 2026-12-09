"""Testes dos estágios que não usam Spark (wordcount, nosql, ml, nlp, dw, viz).

Os valores esperados são recalculados de forma independente (Counter, pandas)
a partir da amostra, e não copiados das saídas do código.
"""
from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path

import pandas as pd
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from mercadofacil.estagios import dw, ml, nlp, nosql, viz, wordcount


def _ler(caminho: Path) -> list[list[str]]:
    with caminho.open(encoding="utf-8", newline="") as fh:
        return list(csv.reader(fh))


# --- wordcount --------------------------------------------------------------


def test_wordcount_confere_com_counter(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "wordcount.csv"
    wordcount.executar(amostra / "titles.txt", saida)
    contagem = Counter(
        p for linha in (amostra / "titles.txt").read_text(encoding="utf-8").splitlines() for p in linha.split()
    )
    esperado = sorted(contagem.items(), key=lambda kv: (-kv[1], kv[0]))
    linhas = _ler(saida)
    assert linhas[0] == ["word", "count"]
    assert [(w, int(c)) for w, c in linhas[1:]] == esperado
    assert saida.read_bytes().count(b"\r") == 0


def test_wordcount_fases_mapreduce() -> None:
    saidas_map = [wordcount.tarefa_map(["a b a\n"]), wordcount.tarefa_map(["b C a\n"])]
    particoes = wordcount.shuffle_sort(saidas_map, num_reducers=2)
    reduzido = dict(p for particao in particoes for p in wordcount.tarefa_reduce(particao))
    assert reduzido == {"a": 3, "b": 2, "C": 1}
    # Cada chave cai em exatamente uma partição.
    chaves = [k for particao in particoes for k, _ in particao]
    assert len(chaves) == len(set(chaves))


def test_wordcount_varios_splits_em_paralelo(tmp_path: Path) -> None:
    arquivo = tmp_path / "t.txt"
    arquivo.write_text("x y\n" * 30 + "z\n", encoding="utf-8")
    assert len(wordcount.dividir_em_splits(arquivo, 7)) == 5
    assert wordcount.contar_palavras(arquivo, linhas_por_split=7) == [("x", 30), ("y", 30), ("z", 1)]


# --- nosql ------------------------------------------------------------------


def test_nosql_contagem_por_categoria(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "catalog_query.json"
    nosql.executar(amostra / "products.json", saida)
    produtos = json.loads((amostra / "products.json").read_text(encoding="utf-8"))
    esperado = dict(sorted(Counter(p["category"] for p in produtos).items()))
    obtido = json.loads(saida.read_text(encoding="utf-8"))
    assert obtido == esperado
    assert list(obtido) == sorted(obtido)


def test_nosql_parser_normaliza_tipos_e_ordem() -> None:
    texto = '[{"title": "t", "price": "10", "brand": "b", "category": "c", "product_id": "7"}]'
    (produto,) = nosql.parse(texto)
    assert list(produto) == list(nosql.CAMPOS)
    assert produto["product_id"] == 7 and isinstance(produto["product_id"], int)
    assert produto["price"] == 10.0 and isinstance(produto["price"], float)


def test_nosql_round_trip_amostra(amostra: Path) -> None:
    x = (amostra / "products.json").read_text(encoding="utf-8")
    assert nosql.parse(nosql.print_catalogo(nosql.parse(x))) == nosql.parse(x)


_texto = st.text(st.characters(blacklist_categories=("Cs",)), max_size=20)
_produto = st.fixed_dictionaries(
    {
        "product_id": st.one_of(st.integers(-10**9, 10**9), st.integers(0, 10**9).map(str)),
        "category": _texto,
        "brand": _texto,
        "price": st.one_of(
            st.floats(allow_nan=False, allow_infinity=False, width=64),
            st.integers(-10**6, 10**6),
        ),
        "title": _texto,
    }
)


@settings(max_examples=300, deadline=None)
@given(st.lists(_produto, max_size=15))
def test_nosql_propriedade_round_trip(produtos: list[dict]) -> None:
    """parse(print(parse(x))) == parse(x) para catálogos arbitrários."""
    x = json.dumps(produtos, ensure_ascii=False)
    uma_vez = nosql.parse(x)
    assert nosql.parse(nosql.print_catalogo(uma_vez)) == uma_vez


def test_colecao_aggregate_match_e_sort() -> None:
    colecao = nosql.ColecaoDocumentos("t")
    colecao.insert_many(
        [{"id": 1, "c": "b", "v": 2}, {"id": 2, "c": "a", "v": 3}, {"id": 3, "c": "b", "v": 5}], chave="id"
    )
    r = colecao.aggregate([{"$group": {"_id": "$c", "s": {"$sum": "$v"}}}, {"$sort": {"s": -1}}])
    assert r == [{"_id": "b", "s": 7}, {"_id": "a", "s": 3}]
    assert colecao.count_documents({"c": "b"}) == 2


# --- ml ---------------------------------------------------------------------


def test_ml_acuracia(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "ml_metrics.json"
    ml.executar(amostra / "features.parquet", saida)
    obtido = json.loads(saida.read_text(encoding="utf-8"))
    assert list(obtido) == ["accuracy"]
    assert 0.0 <= obtido["accuracy"] <= 1.0
    assert obtido["accuracy"] == round(obtido["accuracy"], 4)


# --- nlp --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("texto", "tokens", "sentimento"),
    [
        ("produto excelente adorei recomendo muito", 5, "pos"),
        ("pessimo quebrou rapido nao recomendo", 5, "neg"),  # 3 neg x 2 pos
        ("produto ok dentro do esperado nada demais", 7, "neu"),
        ("bem ruim", 2, "neu"),
        ("", 0, "neu"),
    ],
)
def test_nlp_classificar(texto: str, tokens: int, sentimento: str) -> None:
    assert nlp.classificar(texto) == (tokens, sentimento)


def test_nlp_saida(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "sentiment.csv"
    nlp.executar(amostra / "reviews.jsonl", saida)
    linhas = _ler(saida)
    assert linhas[0] == ["review_id", "tokens", "sentiment"]
    ids = [linha[0] for linha in linhas[1:]]
    assert ids == sorted(ids) and len(ids) == 15
    assert {linha[2] for linha in linhas[1:]} <= {"pos", "neg", "neu"}


# --- dw e viz ---------------------------------------------------------------


def _csv(tmp_path: Path, nome: str, conteudo: str) -> Path:
    caminho = tmp_path / nome
    caminho.write_text(conteudo, encoding="utf-8")
    return caminho


def test_dw_top5_com_empate(tmp_path: Path) -> None:
    entrada = _csv(
        tmp_path,
        "revenue_by_category.csv",
        "category,revenue\na,10.00\nb,30.00\nc,30.00\nd,5.5\ne,1.00\nf,0.10\n",
    )
    saida = tmp_path / "top.csv"
    dw.executar(entrada, saida)
    assert _ler(saida) == [
        ["category", "revenue", "rank"],
        ["b", "30.00", "1"],
        ["c", "30.00", "2"],
        ["a", "10.00", "3"],
        ["d", "5.50", "4"],
        ["e", "1.00", "5"],
    ]


def test_dw_menos_de_5(tmp_path: Path) -> None:
    entrada = _csv(tmp_path, "r.csv", "category,revenue\nx,1.00\ny,2.00\n")
    saida = tmp_path / "top.csv"
    dw.executar(entrada, saida)
    assert [linha[0] for linha in _ler(saida)[1:]] == ["y", "x"]


def test_viz_pct_share(tmp_path: Path) -> None:
    entrada = _csv(tmp_path, "top.csv", "category,revenue,rank\nb,200.00,1\na,100.00,2\nc,33.33,3\n")
    saida = tmp_path / "dash.csv"
    viz.executar(entrada, saida)
    total = 200 + 100 + 33.33
    assert _ler(saida) == [
        ["category", "revenue", "rank", "pct_share"],
        ["b", "200.00", "1", f"{200 / total * 100:.2f}"],
        ["a", "100.00", "2", f"{100 / total * 100:.2f}"],
        ["c", "33.33", "3", f"{33.33 / total * 100:.2f}"],
    ]


def test_referencia_pandas_receita_categoria(amostra: Path) -> None:
    """Sanidade da referência usada nos testes Spark."""
    ev = pd.read_parquet(amostra / "events.parquet")
    assert set(ev["event_type"]) <= {"view", "add_to_cart", "purchase"}
