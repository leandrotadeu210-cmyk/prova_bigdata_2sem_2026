"""Estágio `pipeline`: executa os estágios em sequência e grava o resumo.

Recebe o diretório bruto da amostra, roda cada estágio gravando as saídas
intermediárias num diretório de trabalho (temporário, ou `--artefatos` se
informado) e consolida `pipeline_summary.json`. Uma única SparkSession é
compartilhada pelos estágios Spark.
"""
from __future__ import annotations

import json
import logging
import shutil
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any, Callable

from mercadofacil.comum import escrever_json, ler_csv
from mercadofacil.estagios import dw, ml, nlp, nosql, rdd, sql, stream, viz, wordcount

log = logging.getLogger("mercadofacil.pipeline")

ARQUIVOS_BRUTOS = (
    "titles.txt",
    "events.jsonl",
    "events.parquet",
    "products.json",
    "products.parquet",
    "reviews.jsonl",
    "features.parquet",
)


def _etapa(nome: str, funcao: Callable[[Path, Path], None], entrada: Path, saida: Path) -> None:
    inicio = time.perf_counter()
    funcao(entrada, saida)
    log.info("pipeline: %-9s ok em %.1fs -> %s", nome, time.perf_counter() - inicio, saida.name)


def rodar_estagios(bruto: Path, trabalho: Path) -> dict[str, Path]:
    """Roda os estágios de dados e devolve o caminho de cada saída."""
    faltando = [a for a in ARQUIVOS_BRUTOS if not (bruto / a).exists()]
    if faltando:
        raise FileNotFoundError(f"arquivos ausentes no diretório bruto: {faltando}")

    saidas = {
        "wordcount": trabalho / "wordcount.csv",
        "stream": trabalho / "event_counts.csv",
        "nosql": trabalho / "catalog_query.json",
        "rdd": trabalho / "revenue_by_user.csv",
        "sql": trabalho / "revenue_by_category.csv",
        "ml": trabalho / "ml_metrics.json",
        "nlp": trabalho / "sentiment.csv",
        "dw": trabalho / "top_categories.csv",
        "viz": trabalho / "dashboard_dataset.csv",
    }
    _etapa("wordcount", wordcount.executar, bruto / "titles.txt", saidas["wordcount"])
    _etapa("stream", stream.executar, bruto / "events.jsonl", saidas["stream"])
    _etapa("nosql", nosql.executar, bruto / "products.json", saidas["nosql"])
    _etapa("rdd", rdd.executar, bruto / "events.jsonl", saidas["rdd"])
    _etapa("sql", sql.executar, bruto, saidas["sql"])
    _etapa("ml", ml.executar, bruto / "features.parquet", saidas["ml"])
    _etapa("nlp", nlp.executar, bruto / "reviews.jsonl", saidas["nlp"])
    # Estágios encadeados: a entrada é a saída do estágio anterior.
    _etapa("dw", dw.executar, saidas["sql"], saidas["dw"])
    _etapa("viz", viz.executar, saidas["dw"], saidas["viz"])
    return saidas


def montar_resumo(saidas: dict[str, Path]) -> dict[str, Any]:
    """Consolida as saídas dos estágios no formato de `pipeline_summary.json`."""
    event_counts = {linha["event_type"]: int(linha["count"]) for linha in ler_csv(saidas["stream"])}
    produtos = json.loads(saidas["nosql"].read_text(encoding="utf-8"))
    usuarios = len(ler_csv(saidas["rdd"]))
    ranking = sorted(ler_csv(saidas["dw"]), key=lambda linha: int(linha["rank"]))
    categorias = [linha["category"] for linha in ranking]
    acuracia = json.loads(saidas["ml"].read_text(encoding="utf-8"))["accuracy"]
    contagem = Counter(linha["sentiment"] for linha in ler_csv(saidas["nlp"]))

    return {
        "event_counts": event_counts,
        "products_por_categoria": produtos,
        "usuarios_com_receita": usuarios,
        "categorias_ranqueadas": categorias,
        "top_category": categorias[0] if categorias else None,
        "ml_accuracy": float(acuracia),
        "sentiment_counts": {s: int(contagem.get(s, 0)) for s in ("neg", "neu", "pos")},
    }


def executar(entrada: Path, saida: Path, artefatos: Path | None = None) -> None:
    if not entrada.is_dir():
        raise NotADirectoryError(f"o estágio pipeline espera um diretório: {entrada}")

    tmp = Path(tempfile.mkdtemp(prefix="mf-pipeline-"))
    try:
        saidas = rodar_estagios(entrada, tmp)
        resumo = montar_resumo(saidas)
        escrever_json(saida, resumo)
        if artefatos is not None:
            artefatos.mkdir(parents=True, exist_ok=True)
            for caminho in saidas.values():
                shutil.copy2(caminho, artefatos / caminho.name)
            escrever_json(artefatos / "pipeline_summary.json", resumo)
            log.info("pipeline: artefatos copiados para %s", artefatos)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
