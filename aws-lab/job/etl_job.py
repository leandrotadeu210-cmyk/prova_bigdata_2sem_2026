"""Job ETL da MercadoFacil: raw -> silver (validada) -> gold.

Roda em dois ambientes com o MESMO código:

* AWS Glue 4.0 (Spark 3.3, Python 3.10): os argumentos chegam como
  ``--raw s3://.../raw/ --silver ... --gold ... --quarentena ...`` e são lidos
  com ``awsglue.utils.getResolvedOptions``.
* Local (Spark 3.5.1, ``master local[*]``): mesmos argumentos via ``argparse``,
  apontando para diretórios em disco. Exemplo::

      python aws-lab/job/etl_job.py --raw aws-lab/data/local/raw \\
          --silver aws-lab/data/local/silver --gold aws-lab/data/local/gold \\
          --quarentena aws-lab/data/local/quarentena

Camadas (justificativa em aws-lab/nuvem.md e docs/DECISOES.md):

* raw: arquivos do gerador, sem alteração (events.jsonl/events.parquet,
  products.parquet/products.json, reviews.jsonl, features.parquet). Arquivos
  extras ``events*.jsonl`` (ex.: ``events_sujos.jsonl``) também são lidos.
* silver: Parquet tipado e validado; rejeitados vão para
  ``quarentena/<tabela>/`` com ``motivo`` e ``data_processamento``. Regras em
  aws-lab/REGRAS_SILVER.md. ``eventos`` é particionada por ``ano``/``mes``.
* gold: ``receita_por_categoria`` (mesma regra do estágio ``sql``),
  ``funil_por_categoria`` e ``receita_diaria``, em Parquet.

O job é idempotente: cada execução reprocessa a raw inteira e sobrescreve
silver, quarentena e gold (sem bookmarks).
"""
from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

LOG = logging.getLogger("etl_mercadofacil")

# ---------------------------------------------------------------------------
# Constantes de domínio (ligadas ao gerador; ver REGRAS_SILVER.md)
# ---------------------------------------------------------------------------

#: Domínio fechado de event_type (mesmo conjunto do gerador e do estágio stream).
TIPOS_EVENTO: Tuple[str, ...] = ("view", "add_to_cart", "purchase")

#: Teto padrão de preço. O catálogo vai de 10,00 a 500,00 e o evento varia
#: +-10% sobre o catálogo (máximo teórico 550,00); 1000,00 dá folga de ~80%.
PRECO_MAXIMO_PADRAO = "1000.00"

#: Faixa aceita de ts (epoch em SEGUNDOS): [2020-01-01, 2100-01-01).
#: O gerador começa em 2024-01-01 e, com 5 milhões de eventos, vai até 2033.
#: ts em milissegundos (13 dígitos) cai fora da faixa e é rejeitado.
TS_MINIMO = 1_577_836_800
TS_MAXIMO = 4_102_444_800

#: Razão aceita entre o preço do evento e o preço de catálogo do produto.
#: O gerador aplica +-10%; [0,5; 2,0] só pega erros grosseiros (centavos,
#: produto trocado), sem rejeitar promoções plausíveis.
RAZAO_PRECO_MIN = 0.5
RAZAO_PRECO_MAX = 2.0

#: Tipos usados na silver.
TIPO_PRECO = T.DecimalType(12, 2)

REGEX_INTEIRO = r"^[0-9]+$"
REGEX_DECIMAL = r"^-?[0-9]+(\.[0-9]+)?$"

COLUNAS_EVENTOS = ("event_id", "user_id", "product_id", "event_type", "price", "ts")
#: Coluna em que o leitor JSON guarda a linha inteira quando ela não é JSON válido.
COLUNA_MALFORMADO = "_corrupt_record"
ESQUEMA_EVENTOS_TEXTO = T.StructType(
    [T.StructField(c, T.StringType(), True) for c in COLUNAS_EVENTOS]
    + [T.StructField(COLUNA_MALFORMADO, T.StringType(), True)]
)
ESQUEMA_REVIEWS_TEXTO = T.StructType(
    [
        T.StructField(c, T.StringType(), True)
        for c in ("review_id", "product_id", "rating", "text")
    ]
)
COLUNAS_PRODUTOS = ("product_id", "category", "brand", "price", "title")
COLUNAS_FEATURES = (
    "event_id",
    "price",
    "price_ratio",
    "event_type_idx",
    "user_bucket",
    "converteu",
)


# ---------------------------------------------------------------------------
# Argumentos
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Parametros:
    """Parâmetros de execução do job (iguais no Glue e localmente)."""

    raw: str
    silver: str
    gold: str
    quarentena: str
    preco_maximo: str = PRECO_MAXIMO_PADRAO
    fonte_eventos: str = "jsonl"
    nome_job: str = "etl_local"
    local: bool = True


def _como_uri(caminho: str) -> str:
    """Converte caminho local em URI ``file:`` (o Hadoop no Windows confunde
    ``C:`` com esquema); caminhos com esquema (s3://, file:) passam direto."""
    if "://" in caminho or caminho.startswith("file:"):
        return caminho.rstrip("/")
    # Sem percent-encoding (as_uri trocaria espaço por %20 e o Hadoop não decodifica).
    return "file:///" + Path(caminho).resolve().as_posix().lstrip("/")


def ler_parametros(argv: Sequence[str]) -> Parametros:
    """Lê os argumentos: ``getResolvedOptions`` no Glue, ``argparse`` fora dele."""
    try:
        from awsglue.utils import getResolvedOptions  # type: ignore[import-not-found]
    except ImportError:
        getResolvedOptions = None  # noqa: N806 (nome da API do Glue)

    if getResolvedOptions is not None:
        obrigatorios = ["JOB_NAME", "raw", "silver", "gold", "quarentena"]
        opcionais = [o for o in ("preco_maximo", "fonte_eventos") if f"--{o}" in argv]
        args = getResolvedOptions(list(argv), obrigatorios + opcionais)
        return Parametros(
            raw=args["raw"].rstrip("/"),
            silver=args["silver"].rstrip("/"),
            gold=args["gold"].rstrip("/"),
            quarentena=args["quarentena"].rstrip("/"),
            preco_maximo=args.get("preco_maximo", PRECO_MAXIMO_PADRAO),
            fonte_eventos=args.get("fonte_eventos", "jsonl"),
            nome_job=args["JOB_NAME"],
            local=False,
        )

    parser = argparse.ArgumentParser(description="Job ETL raw -> silver -> gold (execução local).")
    parser.add_argument("--raw", required=True, help="diretório com os arquivos do gerador")
    parser.add_argument("--silver", required=True, help="diretório de saída da silver")
    parser.add_argument("--gold", required=True, help="diretório de saída da gold")
    parser.add_argument("--quarentena", required=True, help="diretório dos rejeitados")
    parser.add_argument("--preco_maximo", default=PRECO_MAXIMO_PADRAO)
    parser.add_argument("--fonte_eventos", choices=("jsonl", "parquet"), default="jsonl")
    ns = parser.parse_args(list(argv[1:]))
    return Parametros(
        raw=_como_uri(ns.raw),
        silver=_como_uri(ns.silver),
        gold=_como_uri(ns.gold),
        quarentena=_como_uri(ns.quarentena),
        preco_maximo=ns.preco_maximo,
        fonte_eventos=ns.fonte_eventos,
    )


# ---------------------------------------------------------------------------
# Motor de regras (funções puras sobre DataFrames; testadas em test_etl_job.py)
# ---------------------------------------------------------------------------

Regra = Tuple[str, Column]
"""Par (motivo, condição de REJEIÇÃO). A condição deve ser null-safe."""


def _vazio(col: Column) -> Column:
    """Verdadeiro se nulo ou só espaços."""
    return col.isNull() | (F.trim(col) == "")


def _inteiro_invalido(col: Column) -> Column:
    """Verdadeiro se não for inteiro positivo escrito só com dígitos."""
    return _vazio(col) | ~F.trim(col).rlike(REGEX_INTEIRO) | (F.trim(col).cast("long") <= 0)


def _preco_invalido(col: Column, preco_maximo: str) -> Column:
    """Verdadeiro se nulo, não numérico (inclui NaN/Infinity), <= 0 ou > teto."""
    texto = F.trim(col)
    valor = texto.cast(T.DecimalType(20, 4))
    return (
        _vazio(col)
        | ~texto.rlike(REGEX_DECIMAL)
        | valor.isNull()
        | (valor <= F.lit(0))
        | (valor > F.lit(preco_maximo).cast(T.DecimalType(20, 4)))
    )


def aplicar_regras(df: DataFrame, regras: Sequence[Regra]) -> DataFrame:
    """Acrescenta a coluna ``motivo`` com o PRIMEIRO motivo de rejeição que
    se aplica (ordem da lista) ou nulo se a linha passou em todas as regras."""
    motivo = F.lit(None).cast("string")
    for nome, condicao in reversed(list(regras)):
        motivo = F.when(F.coalesce(condicao, F.lit(True)), F.lit(nome)).otherwise(motivo)
    return df.withColumn("motivo", motivo)


def marcar_duplicados(df: DataFrame, chave: str, ordem: Sequence[Column]) -> DataFrame:
    """Entre as linhas ainda sem motivo, mantém a primeira de cada ``chave``
    segundo ``ordem`` (determinística) e marca as demais com ``duplicado``."""
    janela = Window.partitionBy(F.trim(F.col(chave))).orderBy(*ordem)
    validas = df.filter(F.col("motivo").isNull()).withColumn("_rn", F.row_number().over(janela))
    validas = validas.withColumn(
        "motivo", F.when(F.col("_rn") > 1, F.lit("duplicado")).otherwise(F.col("motivo"))
    ).drop("_rn")
    return validas.unionByName(df.filter(F.col("motivo").isNotNull()))


def separar(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Divide em (aceitos sem coluna motivo, rejeitados com motivo)."""
    aceitos = df.filter(F.col("motivo").isNull()).drop("motivo")
    rejeitados = df.filter(F.col("motivo").isNotNull())
    return aceitos, rejeitados


# ---------------------------------------------------------------------------
# Silver por tabela
# ---------------------------------------------------------------------------


def validar_produtos(df_texto: DataFrame, preco_maximo: str) -> Tuple[DataFrame, DataFrame]:
    """Valida o catálogo (todas as colunas chegam como texto)."""
    regras: List[Regra] = [
        ("product_id_invalido", _inteiro_invalido(F.col("product_id"))),
        ("categoria_nula", _vazio(F.col("category"))),
        ("preco_invalido", _preco_invalido(F.col("price"), preco_maximo)),
    ]
    marcado = aplicar_regras(df_texto, regras)
    marcado = marcar_duplicados(
        marcado,
        "product_id",
        [F.col("category"), F.col("brand"), F.col("price"), F.col("title")],
    )
    aceitos, rejeitados = separar(marcado)
    aceitos = aceitos.select(
        F.trim("product_id").cast("long").alias("product_id"),
        F.trim("category").alias("category"),
        F.col("brand"),
        F.trim("price").cast(TIPO_PRECO).alias("price"),
        F.col("title"),
    )
    return aceitos, rejeitados


def validar_eventos(
    df_texto: DataFrame, produtos: DataFrame, preco_maximo: str
) -> Tuple[DataFrame, DataFrame]:
    """Valida eventos (colunas como texto) contra o catálogo já validado.

    Ordem das regras: campos obrigatórios e domínios -> produto inexistente
    -> preço divergente do catálogo -> duplicados (só entre os válidos, para
    que uma cópia inválida não "roube" o lugar da válida).
    """
    catalogo = produtos.select(
        F.col("product_id").alias("_pid_catalogo"),
        F.col("price").alias("_preco_catalogo"),
    )
    if COLUNA_MALFORMADO not in df_texto.columns:
        df_texto = df_texto.withColumn(COLUNA_MALFORMADO, F.lit(None).cast("string"))
    pid = F.trim(F.col("product_id")).cast("long")
    df = df_texto.join(F.broadcast(catalogo), pid == F.col("_pid_catalogo"), "left")

    preco = F.trim(F.col("price")).cast(T.DecimalType(20, 4))
    razao = preco / F.col("_preco_catalogo")
    ts_texto = F.trim(F.col("ts"))
    ts_num = ts_texto.cast("long")

    regras: List[Regra] = [
        ("json_malformado", F.col(COLUNA_MALFORMADO).isNotNull()),
        ("event_id_nulo", _vazio(F.col("event_id"))),
        ("user_id_invalido", _inteiro_invalido(F.col("user_id"))),
        ("product_id_invalido", _inteiro_invalido(F.col("product_id"))),
        (
            "event_type_invalido",
            F.col("event_type").isNull() | ~F.col("event_type").isin(*TIPOS_EVENTO),
        ),
        ("preco_invalido", _preco_invalido(F.col("price"), preco_maximo)),
        (
            "ts_invalido",
            _vazio(F.col("ts"))
            | ~ts_texto.rlike(REGEX_INTEIRO)
            | (ts_num < F.lit(TS_MINIMO))
            | (ts_num >= F.lit(TS_MAXIMO)),
        ),
        ("produto_inexistente", F.col("_pid_catalogo").isNull()),
        (
            "preco_divergente_catalogo",
            (razao < F.lit(RAZAO_PRECO_MIN)) | (razao > F.lit(RAZAO_PRECO_MAX)),
        ),
    ]
    marcado = aplicar_regras(df, regras).drop("_pid_catalogo", "_preco_catalogo")
    # Fica o evento de menor ts; empates decididos pelo conteúdo e, por fim,
    # pelo arquivo de origem, para o resultado não depender da ordem de leitura.
    ordem = [
        F.trim("ts").cast("long"),
        F.col("event_type"),
        F.col("product_id"),
        F.col("user_id"),
        F.col("price"),
    ]
    if "arquivo_origem" in marcado.columns:
        ordem.append(F.col("arquivo_origem"))
    marcado = marcar_duplicados(marcado, "event_id", ordem)
    aceitos, rejeitados = separar(marcado)
    ts_ok = F.trim("ts").cast("long")
    aceitos = aceitos.select(
        F.trim("event_id").alias("event_id"),
        F.trim("user_id").cast("long").alias("user_id"),
        F.trim("product_id").cast("long").alias("product_id"),
        F.col("event_type"),
        F.trim("price").cast(TIPO_PRECO).alias("price"),
        ts_ok.alias("ts"),
        F.to_date(F.timestamp_seconds(ts_ok)).alias("event_date"),
    )
    aceitos = aceitos.withColumn("ano", F.year("event_date")).withColumn(
        "mes", F.month("event_date")
    )
    return aceitos, rejeitados


def validar_reviews(df_texto: DataFrame, produtos: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Valida reviews: id, produto, rating 1..5 inteiro e texto não vazio."""
    catalogo = produtos.select(F.col("product_id").alias("_pid_catalogo"))
    df = df_texto.join(
        catalogo, F.trim(F.col("product_id")).cast("long") == F.col("_pid_catalogo"), "left"
    )
    rating = F.trim(F.col("rating"))
    regras: List[Regra] = [
        ("review_id_nulo", _vazio(F.col("review_id"))),
        ("product_id_invalido", _inteiro_invalido(F.col("product_id"))),
        ("rating_invalido", _vazio(F.col("rating")) | ~rating.rlike(r"^[1-5]$")),
        ("texto_nulo", _vazio(F.col("text"))),
        ("produto_inexistente", F.col("_pid_catalogo").isNull()),
    ]
    marcado = aplicar_regras(df, regras).drop("_pid_catalogo")
    marcado = marcar_duplicados(
        marcado, "review_id", [F.col("product_id"), F.col("rating"), F.col("text")]
    )
    aceitos, rejeitados = separar(marcado)
    aceitos = aceitos.select(
        F.trim("review_id").alias("review_id"),
        F.trim("product_id").cast("long").alias("product_id"),
        F.trim("rating").cast("int").alias("rating"),
        F.col("text"),
    )
    return aceitos, rejeitados


def validar_features(df_texto: DataFrame, preco_maximo: str) -> Tuple[DataFrame, DataFrame]:
    """Valida features: id, rótulo binário, preço e índices inteiros."""
    regras: List[Regra] = [
        ("event_id_nulo", _vazio(F.col("event_id"))),
        ("rotulo_invalido", F.col("converteu").isNull() | ~F.trim("converteu").isin("0", "1")),
        ("preco_invalido", _preco_invalido(F.col("price"), preco_maximo)),
        (
            "price_ratio_invalido",
            F.trim("price_ratio").cast("double").isNull()
            | F.isnan(F.trim("price_ratio").cast("double"))
            | (F.trim("price_ratio").cast("double") <= 0),
        ),
        ("event_type_idx_invalido", ~F.trim("event_type_idx").isin("0", "1", "2")),
        ("user_bucket_invalido", ~F.trim("user_bucket").rlike(r"^[0-9]$")),
    ]
    marcado = aplicar_regras(df_texto, regras)
    marcado = marcar_duplicados(marcado, "event_id", [F.col("price"), F.col("price_ratio")])
    aceitos, rejeitados = separar(marcado)
    aceitos = aceitos.select(
        F.trim("event_id").alias("event_id"),
        F.trim("price").cast(TIPO_PRECO).alias("price"),
        F.trim("price_ratio").cast("double").alias("price_ratio"),
        F.trim("event_type_idx").cast("int").alias("event_type_idx"),
        F.trim("user_bucket").cast("int").alias("user_bucket"),
        F.trim("converteu").cast("int").alias("converteu"),
    )
    return aceitos, rejeitados


# ---------------------------------------------------------------------------
# Gold
# ---------------------------------------------------------------------------


def gold_receita_por_categoria(eventos: DataFrame, produtos: DataFrame) -> DataFrame:
    """Soma de events.price dos ``purchase`` por products.category (regra do
    estágio ``sql``), em DECIMAL para não acumular erro de ponto flutuante."""
    compras = eventos.filter(F.col("event_type") == "purchase")
    return (
        compras.join(produtos.select("product_id", "category"), "product_id", "inner")
        .groupBy("category")
        .agg(
            F.sum("price").cast(T.DecimalType(18, 2)).alias("revenue"),
            F.count(F.lit(1)).alias("qtd_compras"),
        )
        .orderBy("category")
    )


def gold_funil_por_categoria(eventos: DataFrame, produtos: DataFrame) -> DataFrame:
    """Visualizações, carrinhos e compras por categoria e taxas de conversão (%)."""
    base = eventos.join(produtos.select("product_id", "category"), "product_id", "inner")
    funil = base.groupBy("category").agg(
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("long").alias("views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0))
        .cast("long")
        .alias("carrinhos"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0))
        .cast("long")
        .alias("compras"),
    )

    def _pct(num: str, den: str) -> Column:
        return F.when(
            F.col(den) > 0,
            F.round(F.col(num).cast(T.DecimalType(20, 4)) * 100 / F.col(den), 2),
        ).cast(T.DecimalType(7, 2))

    return (
        funil.withColumn("taxa_view_carrinho_pct", _pct("carrinhos", "views"))
        .withColumn("taxa_view_compra_pct", _pct("compras", "views"))
        .orderBy("category")
    )


def gold_receita_diaria(eventos: DataFrame) -> DataFrame:
    """Receita e nº de compras por dia (event_date em UTC)."""
    return (
        eventos.filter(F.col("event_type") == "purchase")
        .groupBy("event_date")
        .agg(
            F.sum("price").cast(T.DecimalType(18, 2)).alias("revenue"),
            F.count(F.lit(1)).alias("qtd_compras"),
        )
        .orderBy("event_date")
    )


# ---------------------------------------------------------------------------
# Leitura da raw
# ---------------------------------------------------------------------------


def _hadoop_fs(spark: SparkSession, caminho: str):  # noqa: ANN202 (objeto JVM)
    jvm = spark.sparkContext._jvm  # type: ignore[attr-defined]
    conf = spark.sparkContext._jsc.hadoopConfiguration()  # type: ignore[attr-defined]
    path = jvm.org.apache.hadoop.fs.Path(caminho)
    return path.getFileSystem(conf), path


def listar(spark: SparkSession, padrao: str) -> List[str]:
    """Lista arquivos que casam com o glob (funciona em s3:// e file:)."""
    fs, path = _hadoop_fs(spark, padrao)
    status = fs.globStatus(path)
    if status is None:
        return []
    return sorted(str(s.getPath().toString()) for s in status if s.isFile())


def _como_texto(df: DataFrame, colunas: Sequence[str]) -> DataFrame:
    """Converte todas as colunas para texto (mesma validação p/ JSON e Parquet)."""
    existentes = set(df.columns)
    return df.select(
        *[
            (F.col(c).cast("string") if c in existentes else F.lit(None).cast("string")).alias(c)
            for c in colunas
        ]
    )


def ler_eventos(spark: SparkSession, p: Parametros) -> DataFrame:
    """Lê events*.jsonl (padrão) ou events*.parquet da raw, tudo como texto.

    Só UM formato é lido: o gerador grava os mesmos eventos em JSONL e em
    Parquet, e ler os dois duplicaria cada event_id.
    """
    if p.fonte_eventos == "parquet":
        arquivos = listar(spark, f"{p.raw}/events*.parquet")
        if not arquivos:
            raise FileNotFoundError(f"nenhum events*.parquet em {p.raw}")
        df = spark.read.parquet(*arquivos)
        df = _como_texto(df, ESQUEMA_EVENTOS_TEXTO.names)
    else:
        arquivos = listar(spark, f"{p.raw}/events*.jsonl")
        if not arquivos:
            raise FileNotFoundError(f"nenhum events*.jsonl em {p.raw}")
        # Esquema todo em texto: número, string ou lixo chegam intactos e a
        # validação decide. Linha que não é JSON vira tudo nulo -> event_id_nulo.
        df = spark.read.schema(ESQUEMA_EVENTOS_TEXTO).option("mode", "PERMISSIVE").json(arquivos)
    LOG.info("eventos: lendo %d arquivo(s): %s", len(arquivos), arquivos)
    return df.withColumn("arquivo_origem", F.input_file_name())


def ler_produtos(spark: SparkSession, p: Parametros) -> DataFrame:
    """Prefere products.parquet (tipado); cai para products.json (array)."""
    parquet = listar(spark, f"{p.raw}/products.parquet")
    if parquet:
        df = spark.read.parquet(*parquet)
    else:
        json = listar(spark, f"{p.raw}/products.json")
        if not json:
            raise FileNotFoundError(f"nem products.parquet nem products.json em {p.raw}")
        df = spark.read.option("multiLine", True).option("primitivesAsString", True).json(json)
    return _como_texto(df, COLUNAS_PRODUTOS)


def ler_reviews(spark: SparkSession, p: Parametros) -> Optional[DataFrame]:
    arquivos = listar(spark, f"{p.raw}/reviews*.jsonl")
    if not arquivos:
        LOG.warning("reviews: nenhum reviews*.jsonl em %s; tabela ignorada", p.raw)
        return None
    return spark.read.schema(ESQUEMA_REVIEWS_TEXTO).json(arquivos)


def ler_features(spark: SparkSession, p: Parametros) -> Optional[DataFrame]:
    arquivos = listar(spark, f"{p.raw}/features*.parquet")
    if not arquivos:
        LOG.warning("features: nenhum features*.parquet em %s; tabela ignorada", p.raw)
        return None
    return _como_texto(spark.read.parquet(*arquivos), COLUNAS_FEATURES)


# ---------------------------------------------------------------------------
# Escrita e contagens
# ---------------------------------------------------------------------------


def gravar_quarentena(
    rejeitados: DataFrame, destino: str, data_processamento: str
) -> None:
    """Grava rejeitados (colunas originais em texto + motivo + data)."""
    if COLUNA_MALFORMADO in rejeitados.columns:
        # Nome sem "_" inicial, mais fácil de consultar no Athena.
        rejeitados = rejeitados.withColumnRenamed(COLUNA_MALFORMADO, "linha_malformada")
    (
        rejeitados.withColumn("data_processamento", F.lit(data_processamento))
        .coalesce(1)
        .write.mode("overwrite")
        .parquet(destino)
    )


def contar(
    tabela: str, lidos: int, aceitos: DataFrame, rejeitados: DataFrame
) -> Dict[str, object]:
    """Conta aceitos/rejeitados por motivo e registra no log."""
    n_aceitos = aceitos.count()
    por_motivo = {
        r["motivo"]: int(r["qtd"])
        for r in rejeitados.groupBy("motivo").agg(F.count(F.lit(1)).alias("qtd")).collect()
    }
    n_rejeitados = sum(por_motivo.values())
    LOG.info(
        "CONTAGEM tabela=%s lidos=%d aceitos=%d rejeitados=%d por_motivo=%s",
        tabela,
        lidos,
        n_aceitos,
        n_rejeitados,
        dict(sorted(por_motivo.items())),
    )
    if lidos != n_aceitos + n_rejeitados:
        raise RuntimeError(
            f"{tabela}: lidos ({lidos}) != aceitos ({n_aceitos}) + rejeitados ({n_rejeitados})"
        )
    return {"lidos": lidos, "aceitos": n_aceitos, "rejeitados": por_motivo}


def processar_tabela(
    nome: str,
    lidos_df: DataFrame,
    validador,  # noqa: ANN001 (callable DataFrame -> (aceitos, rejeitados))
    p: Parametros,
    data_proc: str,
    particoes: Optional[Sequence[str]] = None,
) -> Tuple[DataFrame, Dict[str, object]]:
    """Valida, grava silver e quarentena e devolve (silver relida, contagens)."""
    lidos_df = lidos_df.cache()
    lidos = lidos_df.count()
    aceitos, rejeitados = validador(lidos_df)
    aceitos = aceitos.cache()
    rejeitados = rejeitados.cache()
    contagem = contar(nome, lidos, aceitos, rejeitados)

    destino_silver = f"{p.silver}/{nome}"
    if particoes:
        # 1 arquivo por partição (ano/mes): evita milhares de arquivos pequenos.
        aceitos.repartition(*particoes).write.mode("overwrite").partitionBy(*particoes).parquet(
            destino_silver
        )
    else:
        aceitos.write.mode("overwrite").parquet(destino_silver)
    gravar_quarentena(rejeitados, f"{p.quarentena}/{nome}", data_proc)
    LOG.info("silver gravada em %s; quarentena em %s/%s", destino_silver, p.quarentena, nome)

    lidos_df.unpersist()
    rejeitados.unpersist()
    return aceitos, contagem


def gravar_gold(df: DataFrame, destino: str) -> int:
    """Gold é pequena (dezenas a milhares de linhas): 1 arquivo por tabela."""
    df = df.cache()
    df.coalesce(1).write.mode("overwrite").parquet(destino)
    n = df.count()
    LOG.info("gold gravada em %s (%d linhas)", destino, n)
    return n


# ---------------------------------------------------------------------------
# Orquestração
# ---------------------------------------------------------------------------


def criar_spark(p: Parametros):  # noqa: ANN201 (SparkSession e Job opcional do Glue)
    """Cria a sessão: GlueContext no Glue, local[*] fora dele."""
    if not p.local:
        from awsglue.context import GlueContext  # type: ignore[import-not-found]
        from awsglue.job import Job  # type: ignore[import-not-found]
        from pyspark.context import SparkContext

        sc = SparkContext.getOrCreate()
        glue = GlueContext(sc)
        spark = glue.spark_session
        job = Job(glue)
        job.init(p.nome_job, {"JOB_NAME": p.nome_job})
    else:
        spark = (
            SparkSession.builder.master("local[*]")
            .appName("etl_mercadofacil_local")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        job = None
    # Datas de evento derivadas de ts sempre em UTC, independente da máquina.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # Cada execução reprocessa a raw inteira: a silver inteira é substituída
    # (modo estático), sem sobrar partição de execução anterior.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    return spark, job


def executar(spark: SparkSession, p: Parametros) -> Dict[str, Dict[str, object]]:
    """Executa raw -> silver -> gold e devolve as contagens por tabela."""
    data_proc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    contagens: Dict[str, Dict[str, object]] = {}
    LOG.info("início: raw=%s silver=%s gold=%s quarentena=%s", p.raw, p.silver, p.gold, p.quarentena)

    produtos, contagens["produtos"] = processar_tabela(
        "produtos",
        ler_produtos(spark, p),
        lambda df: validar_produtos(df, p.preco_maximo),
        p,
        data_proc,
    )

    eventos, contagens["eventos"] = processar_tabela(
        "eventos",
        ler_eventos(spark, p),
        lambda df: validar_eventos(df, produtos, p.preco_maximo),
        p,
        data_proc,
        particoes=["ano", "mes"],
    )

    reviews_raw = ler_reviews(spark, p)
    if reviews_raw is not None:
        _, contagens["reviews"] = processar_tabela(
            "reviews", reviews_raw, lambda df: validar_reviews(df, produtos), p, data_proc
        )

    features_raw = ler_features(spark, p)
    if features_raw is not None:
        _, contagens["features"] = processar_tabela(
            "features", features_raw, lambda df: validar_features(df, p.preco_maximo), p, data_proc
        )

    contagens["gold"] = {
        "receita_por_categoria": gravar_gold(
            gold_receita_por_categoria(eventos, produtos), f"{p.gold}/receita_por_categoria"
        ),
        "funil_por_categoria": gravar_gold(
            gold_funil_por_categoria(eventos, produtos), f"{p.gold}/funil_por_categoria"
        ),
        "receita_diaria": gravar_gold(gold_receita_diaria(eventos), f"{p.gold}/receita_diaria"),
    }
    LOG.info("RESUMO %s", contagens)
    return contagens


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        stream=sys.stdout,
    )
    p = ler_parametros(sys.argv if argv is None else argv)
    spark, job = criar_spark(p)
    try:
        executar(spark, p)
        if job is not None:
            job.commit()
    finally:
        if p.local:
            spark.stop()
    return 0


if __name__ == "__main__":
    # No Glue, qualquer SystemExit (mesmo com código 0) marca a execução como
    # FAILED. Só encerra explicitamente quando há código de erro.
    codigo = main()
    if codigo:
        raise SystemExit(codigo)
