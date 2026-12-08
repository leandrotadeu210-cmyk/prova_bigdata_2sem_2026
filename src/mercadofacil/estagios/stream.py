"""Estágio `stream`: contagem de eventos por tipo com Spark Structured Streaming.

O arquivo `events.jsonl` é tratado como uma **fonte de fluxo**: ele é fatiado
em lotes de linhas (como mensagens chegando em partições de um tópico Kafka)
gravados num diretório monitorado. O Spark consome esse diretório com
`readStream`, um arquivo por micro-lote (`maxFilesPerTrigger=1`), e mantém o
estado da agregação `groupBy(event_type).count()` entre os micro-lotes.
A saída `complete` reflete o resultado acumulado depois de consumir tudo.
"""
from __future__ import annotations

import logging
import tempfile
from pathlib import Path

from mercadofacil.comum import escrever_csv, obter_spark, resolver_arquivo

log = logging.getLogger("mercadofacil.stream")

#: Linhas por "mensagem/lote" entregue ao fluxo.
LINHAS_POR_LOTE = 20
#: Limite de lotes, para arquivos grandes não virarem milhares de micro-lotes.
MAX_LOTES = 50


def fatiar_em_lotes(origem: Path, destino: Path) -> int:
    """Divide o JSONL em arquivos-lote no diretório monitorado pelo fluxo."""
    with origem.open("r", encoding="utf-8") as fh:
        linhas = [linha if linha.endswith("\n") else linha + "\n" for linha in fh if linha.strip()]
    tamanho = max(LINHAS_POR_LOTE, -(-len(linhas) // MAX_LOTES))
    lotes = [linhas[i : i + tamanho] for i in range(0, len(linhas), tamanho)]
    for numero, lote in enumerate(lotes):
        (destino / f"lote-{numero:05d}.jsonl").write_text("".join(lote), encoding="utf-8")
    return len(lotes)


def contar_eventos_em_fluxo(caminho: Path) -> list[tuple[str, int]]:
    """Consome os eventos como fluxo e devolve a contagem acumulada por tipo."""
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    spark = obter_spark()
    esquema = StructType(
        [
            StructField("event_id", StringType()),
            StructField("user_id", LongType()),
            StructField("product_id", LongType()),
            StructField("event_type", StringType()),
            StructField("price", DoubleType()),
            StructField("ts", LongType()),
        ]
    )

    with tempfile.TemporaryDirectory(prefix="mf-stream-") as tmp:
        entrada_fluxo = Path(tmp) / "entrada"
        entrada_fluxo.mkdir()
        checkpoint = Path(tmp) / "checkpoint"
        n_lotes = fatiar_em_lotes(caminho, entrada_fluxo)
        log.info("fluxo: %d lote(s) a consumir", n_lotes)

        eventos = (
            spark.readStream.schema(esquema)
            .option("maxFilesPerTrigger", 1)
            .json(str(entrada_fluxo))
        )
        contagem = eventos.where("event_type IS NOT NULL").groupBy("event_type").count()

        consulta = (
            contagem.writeStream.outputMode("complete")
            .format("memory")
            .queryName("contagem_eventos")
            .option("checkpointLocation", str(checkpoint))
            .trigger(availableNow=True)
            .start()
        )
        consulta.awaitTermination()
        log.info("fluxo: %d micro-lote(s) processado(s)", len(consulta.recentProgress))

        linhas = spark.sql(
            "SELECT event_type, `count` FROM contagem_eventos ORDER BY event_type"
        ).collect()

    return [(linha["event_type"], int(linha["count"])) for linha in linhas]


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "events.jsonl")
    resultado = sorted(contar_eventos_em_fluxo(caminho))
    escrever_csv(saida, ["event_type", "count"], resultado)
