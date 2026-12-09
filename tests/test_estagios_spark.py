"""Testes dos estágios Spark (stream, rdd, sql) e do pipeline integrado.

As referências são calculadas com pandas, de forma independente do Spark.
"""
from __future__ import annotations

import csv
import inspect
import json
import sys
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyspark")

from mercadofacil.estagios import pipeline, rdd, sql, stream  # noqa: E402


def _ler(caminho: Path) -> list[list[str]]:
    with caminho.open(encoding="utf-8", newline="") as fh:
        return list(csv.reader(fh))


#: No Windows, o Structured Streaming exige a biblioteca nativa do Hadoop
#: (hadoop.dll) para listar o diretório monitorado; no Linux/container roda.
sem_hadoop_nativo = pytest.mark.skipif(
    sys.platform == "win32", reason="Structured Streaming exige hadoop.dll no Windows; validar no container"
)


def _centavos(serie: pd.Series) -> int:
    return sum(int(Decimal(str(v)) * 100) for v in serie)


@sem_hadoop_nativo
def test_stream_contagem(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "event_counts.csv"
    stream.executar(amostra / "events.jsonl", saida)
    ev = pd.read_json(amostra / "events.jsonl", lines=True)
    esperado = sorted(ev["event_type"].value_counts().items())
    linhas = _ler(saida)
    assert linhas[0] == ["event_type", "count"]
    assert [(t, int(c)) for t, c in linhas[1:]] == esperado


def test_stream_usa_readstream() -> None:
    codigo = inspect.getsource(stream)
    assert "readStream" in codigo and "writeStream" in codigo


def test_rdd_receita_por_usuario(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "revenue_by_user.csv"
    rdd.executar(amostra / "events.jsonl", saida)
    ev = pd.read_json(amostra / "events.jsonl", lines=True)
    compras = ev[ev["event_type"] == "purchase"]
    esperado = [
        (str(u), f"{Decimal(_centavos(g['price'])) / 100:.2f}")
        for u, g in sorted(compras.groupby("user_id"), key=lambda kv: kv[0])
    ]
    linhas = _ler(saida)
    assert linhas[0] == ["user_id", "revenue"]
    assert [tuple(linha) for linha in linhas[1:]] == esperado


def test_sql_receita_por_categoria(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "revenue_by_category.csv"
    sql.executar(amostra, saida)
    ev = pd.read_parquet(amostra / "events.parquet")
    pr = pd.read_parquet(amostra / "products.parquet")
    junto = ev[ev["event_type"] == "purchase"].merge(pr[["product_id", "category"]], on="product_id")
    esperado = [
        (c, f"{Decimal(_centavos(g['price'])) / 100:.2f}") for c, g in sorted(junto.groupby("category"))
    ]
    linhas = _ler(saida)
    assert linhas[0] == ["category", "revenue"]
    assert [tuple(linha) for linha in linhas[1:]] == esperado


@sem_hadoop_nativo
def test_pipeline_resumo(amostra: Path, tmp_path: Path) -> None:
    saida = tmp_path / "pipeline_summary.json"
    artefatos = tmp_path / "artefatos"
    pipeline.executar(amostra, saida, artefatos=artefatos)
    resumo = json.loads(saida.read_text(encoding="utf-8"))
    assert set(resumo) == {
        "event_counts",
        "products_por_categoria",
        "usuarios_com_receita",
        "categorias_ranqueadas",
        "top_category",
        "ml_accuracy",
        "sentiment_counts",
    }
    assert list(resumo["sentiment_counts"]) == ["neg", "neu", "pos"]
    assert sum(resumo["sentiment_counts"].values()) == 15
    assert sum(resumo["event_counts"].values()) == 60
    assert resumo["top_category"] == resumo["categorias_ranqueadas"][0]
    assert isinstance(resumo["usuarios_com_receita"], int)
    for nome in ("revenue_by_category.csv", "top_categories.csv", "dashboard_dataset.csv"):
        assert (artefatos / nome).exists()
