"""Testes das regras da silver e da gold do job (Spark local, DataFrames pequenos).

Rodar a partir da raiz do repositório::

    python -m pytest aws-lab/job/test_etl_job.py -q
"""
from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path
from typing import Dict, Iterator, List, Optional

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

import etl_job  # noqa: E402

TEXTO_EVENTOS = T.StructType(
    [T.StructField(c, T.StringType(), True) for c in etl_job.COLUNAS_EVENTOS]
)
TEXTO_PRODUTOS = T.StructType(
    [T.StructField(c, T.StringType(), True) for c in etl_job.COLUNAS_PRODUTOS]
)


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    sessao = (
        SparkSession.builder.master("local[1]")
        .appName("teste_etl_job")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield sessao
    sessao.stop()


def _produtos(spark: SparkSession) -> DataFrame:
    linhas = [
        ("2000", "livros", "acme", "100.00", "super livro acme"),
        ("2001", "casa", "globex", "50.00", "mega panela globex"),
    ]
    texto = spark.createDataFrame(linhas, TEXTO_PRODUTOS)
    aceitos, _ = etl_job.validar_produtos(texto, "1000.00")
    return aceitos


def _evento(
    event_id: Optional[str] = "evt-1",
    user_id: Optional[str] = "1000",
    product_id: Optional[str] = "2000",
    event_type: Optional[str] = "purchase",
    price: Optional[str] = "101.50",
    ts: Optional[str] = "1704067200",
) -> tuple:
    return (event_id, user_id, product_id, event_type, price, ts)


def _motivos(spark: SparkSession, linhas: List[tuple]) -> Dict[Optional[str], int]:
    texto = spark.createDataFrame(linhas, TEXTO_EVENTOS)
    aceitos, rejeitados = etl_job.validar_eventos(texto, _produtos(spark), "1000.00")
    resultado: Dict[Optional[str], int] = {None: aceitos.count()}
    for r in rejeitados.groupBy("motivo").count().collect():
        resultado[r["motivo"]] = r["count"]
    return resultado


def test_evento_valido_passa_tipado(spark: SparkSession) -> None:
    texto = spark.createDataFrame([_evento()], TEXTO_EVENTOS)
    aceitos, rejeitados = etl_job.validar_eventos(texto, _produtos(spark), "1000.00")
    assert rejeitados.count() == 0
    linha = aceitos.collect()[0]
    assert linha["price"] == Decimal("101.50")
    assert linha["user_id"] == 1000 and linha["ts"] == 1704067200
    assert str(linha["event_date"]) == "2024-01-01"
    assert (linha["ano"], linha["mes"]) == (2024, 1)


@pytest.mark.parametrize(
    ("evento", "motivo"),
    [
        (_evento(event_id=None), "event_id_nulo"),
        (_evento(event_id="  "), "event_id_nulo"),
        (_evento(user_id="abc"), "user_id_invalido"),
        (_evento(product_id=None), "product_id_invalido"),
        (_evento(product_id="-3"), "product_id_invalido"),
        (_evento(event_type="click"), "event_type_invalido"),
        (_evento(event_type=None), "event_type_invalido"),
        (_evento(event_type="Purchase"), "event_type_invalido"),
        (_evento(price=None), "preco_invalido"),
        (_evento(price="0"), "preco_invalido"),
        (_evento(price="-1.00"), "preco_invalido"),
        (_evento(price="abc"), "preco_invalido"),
        (_evento(price="NaN"), "preco_invalido"),
        (_evento(price="1000.01"), "preco_invalido"),
        (_evento(ts=None), "ts_invalido"),
        (_evento(ts="1704067200000"), "ts_invalido"),
        (_evento(ts="2024-01-01"), "ts_invalido"),
        (_evento(product_id="9999"), "produto_inexistente"),
        (_evento(price="400.00"), "preco_divergente_catalogo"),
    ],
)
def test_regras_de_eventos(spark: SparkSession, evento: tuple, motivo: str) -> None:
    assert _motivos(spark, [evento]) == {None: 0, motivo: 1}


def test_primeiro_motivo_vence(spark: SparkSession) -> None:
    # event_type e preço inválidos: vale a regra que vem antes na lista.
    assert _motivos(spark, [_evento(event_type="x", price="abc")]) == {
        None: 0,
        "event_type_invalido": 1,
    }


def test_duplicado_mantem_menor_ts(spark: SparkSession) -> None:
    linhas = [
        _evento(ts="1704067260", price="99.00"),
        _evento(ts="1704067200", price="101.50"),
        _evento(ts="1704067200", price="101.50"),
    ]
    texto = spark.createDataFrame(linhas, TEXTO_EVENTOS)
    aceitos, rejeitados = etl_job.validar_eventos(texto, _produtos(spark), "1000.00")
    assert [r["ts"] for r in aceitos.collect()] == [1704067200]
    assert [r["motivo"] for r in rejeitados.collect()] == ["duplicado", "duplicado"]


def test_copia_invalida_nao_rouba_lugar_da_valida(spark: SparkSession) -> None:
    linhas = [_evento(ts="1"), _evento()]  # ts=1 é inválido e "menor"
    resultado = _motivos(spark, linhas)
    assert resultado == {None: 1, "ts_invalido": 1}


def test_produtos_regras(spark: SparkSession) -> None:
    linhas = [
        ("2000", "livros", "acme", "100.00", "a"),
        ("2000", "livros", "acme", "100.00", "a"),
        ("abc", "livros", "acme", "100.00", "b"),
        ("2002", None, "acme", "100.00", "c"),
        ("2003", "casa", "acme", "0", "d"),
    ]
    aceitos, rejeitados = etl_job.validar_produtos(
        spark.createDataFrame(linhas, TEXTO_PRODUTOS), "1000.00"
    )
    assert aceitos.count() == 1
    motivos = sorted(r["motivo"] for r in rejeitados.collect())
    assert motivos == ["categoria_nula", "duplicado", "preco_invalido", "product_id_invalido"]


def test_reviews_regras(spark: SparkSession) -> None:
    esquema = T.StructType(
        [T.StructField(c, T.StringType(), True) for c in ("review_id", "product_id", "rating", "text")]
    )
    linhas = [
        ("rev-1", "2000", "5", "otima qualidade"),
        ("rev-2", "2000", "7", "x"),
        ("rev-3", "2000", "4.5", "x"),
        ("rev-4", "2000", "3", None),
        ("rev-5", "9999", "3", "x"),
    ]
    aceitos, rejeitados = etl_job.validar_reviews(
        spark.createDataFrame(linhas, esquema), _produtos(spark)
    )
    assert [r["review_id"] for r in aceitos.collect()] == ["rev-1"]
    motivos = sorted(r["motivo"] for r in rejeitados.collect())
    assert motivos == ["produto_inexistente", "rating_invalido", "rating_invalido", "texto_nulo"]


def test_gold_receita_por_categoria_em_decimal(spark: SparkSession) -> None:
    linhas = [
        _evento(event_id="e1", price="100.10"),
        _evento(event_id="e2", price="100.20"),
        _evento(event_id="e3", event_type="view", price="100.00"),
        _evento(event_id="e4", product_id="2001", price="50.01"),
    ]
    produtos = _produtos(spark)
    eventos, _ = etl_job.validar_eventos(
        spark.createDataFrame(linhas, TEXTO_EVENTOS), produtos, "1000.00"
    )
    receita = {
        r["category"]: r["revenue"]
        for r in etl_job.gold_receita_por_categoria(eventos, produtos).collect()
    }
    assert receita == {"casa": Decimal("50.01"), "livros": Decimal("200.30")}

    funil = {r["category"]: r for r in etl_job.gold_funil_por_categoria(eventos, produtos).collect()}
    assert (funil["livros"]["views"], funil["livros"]["compras"]) == (1, 2)
    assert funil["livros"]["taxa_view_compra_pct"] == Decimal("200.00")
    assert funil["casa"]["taxa_view_compra_pct"] is None  # sem views: taxa indefinida
