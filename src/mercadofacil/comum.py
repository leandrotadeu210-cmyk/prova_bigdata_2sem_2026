"""Utilitários compartilhados: escrita de saídas, valores monetários e Spark."""
from __future__ import annotations

import csv
import json
import logging
import os
import sys
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Iterable, Sequence

log = logging.getLogger("mercadofacil.comum")

_spark = None


# ---------------------------------------------------------------------------
# Entradas
# ---------------------------------------------------------------------------


def resolver_arquivo(entrada: Path, nome_padrao: str) -> Path:
    """Aceita o arquivo diretamente ou um diretório que o contenha."""
    if entrada.is_dir():
        candidato = entrada / nome_padrao
        if not candidato.exists():
            raise FileNotFoundError(f"{nome_padrao} não encontrado em {entrada}")
        return candidato
    return entrada


def ler_jsonl(caminho: Path) -> list[dict]:
    """Lê JSON Lines ignorando linhas em branco."""
    with caminho.open("r", encoding="utf-8") as fh:
        return [json.loads(linha) for linha in fh if linha.strip()]


def ler_csv(caminho: Path) -> list[dict[str, str]]:
    """Lê CSV com cabeçalho como lista de dicionários."""
    with caminho.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


# ---------------------------------------------------------------------------
# Saídas (regras gerais do enunciado)
# ---------------------------------------------------------------------------


def escrever_csv(caminho: Path, cabecalho: Sequence[str], linhas: Iterable[Sequence[Any]]) -> None:
    """CSV UTF-8, separador vírgula, cabeçalho, quebra de linha \\n, sem índice."""
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with caminho.open("w", encoding="utf-8", newline="") as fh:
        escritor = csv.writer(fh, delimiter=",", lineterminator="\n")
        escritor.writerow(cabecalho)
        for linha in linhas:
            escritor.writerow(linha)


def escrever_json(caminho: Path, objeto: Any) -> None:
    """JSON UTF-8 com chaves ordenadas."""
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with caminho.open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(objeto, fh, ensure_ascii=False, sort_keys=True, indent=2)
        fh.write("\n")


# ---------------------------------------------------------------------------
# Valores monetários
# ---------------------------------------------------------------------------


def para_centavos(valor: Any) -> int:
    """Converte um preço (float/str) em centavos inteiros, sem erro de ponto flutuante."""
    return int((Decimal(str(valor)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def formatar_centavos(centavos: int) -> str:
    """Formata centavos inteiros com exatamente 2 casas decimais."""
    return f"{Decimal(centavos) / 100:.2f}"


def formatar_2casas(valor: Any) -> str:
    """Formata um número com exatamente 2 casas (`f"{x:.2f}"`)."""
    return f"{valor:.2f}"


# ---------------------------------------------------------------------------
# Spark (sessão local única, sem rede e sem UI)
# ---------------------------------------------------------------------------


def obter_spark():  # -> pyspark.sql.SparkSession
    """Cria (uma vez) a SparkSession local usada por todos os estágios Spark."""
    global _spark
    if _spark is not None:
        return _spark

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Os workers Python do Spark precisam importar este pacote (funções do RDD).
    raiz_src = str(Path(__file__).resolve().parents[1])
    caminhos = os.environ.get("PYTHONPATH", "").split(os.pathsep)
    if raiz_src not in caminhos:
        os.environ["PYTHONPATH"] = os.pathsep.join([raiz_src, *filter(None, caminhos)])

    from pyspark.sql import SparkSession

    _spark = (
        SparkSession.builder.master("local[*]")
        .appName("mercadofacil")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    _spark.sparkContext.setLogLevel("ERROR")
    log.info("SparkSession local iniciada (Spark %s)", _spark.version)
    return _spark


def parar_spark() -> None:
    """Encerra a SparkSession, se tiver sido criada."""
    global _spark
    if _spark is not None:
        _spark.stop()
        _spark = None
