"""Métricas de Big Data dos dados da MercadoFacil (apoio a docs/fundamentos.md).

Lê os arquivos gerados por ``gerar_dados.py`` (amostra ou escala) e calcula,
sem carregar o JSONL inteiro em memória:

- tamanho em bytes e nº de linhas/registros de cada arquivo;
- razão de tamanho JSONL/Parquet dos eventos (efeito do formato colunar);
- distribuição de ``event_type``, taxa de conversão e receita;
- nº de usuários e de produtos distintos;
- faixa de ``ts`` (intervalo coberto e eventos por segundo implícitos);
- distribuição de ``rating`` das reviews;
- indicadores de veracidade (duplicatas, nulos, coerência título x categoria);
- tempo de leitura (opcional) de uma coluna no Parquet vs. o JSONL inteiro;
- conta de blocos HDFS (128 MB, replicação 3) para o ``events.jsonl``.

Uso (a partir da raiz do repositório)::

    python scripts/metricas_fundamentos.py --entrada data/amostra
    python scripts/metricas_fundamentos.py --entrada aws-lab/data/escala \
        --saida aws-lab/data/metricas_escala.json --medir-leitura
"""
from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.json as pj
import pyarrow.parquet as pq

#: Arquivos esperados na saída do gerador.
ARQUIVOS: tuple[str, ...] = (
    "events.jsonl",
    "events.parquet",
    "products.json",
    "products.parquet",
    "reviews.jsonl",
    "features.parquet",
    "titles.txt",
)

#: Parâmetros do HDFS usados na seção extra de fundamentos.
BLOCO_HDFS_BYTES = 128 * 1024 * 1024  # 134.217.728 bytes
REPLICACAO_HDFS = 3

#: Tamanho do buffer de leitura para contar linhas sem carregar o arquivo.
TAMANHO_BUFFER = 16 * 1024 * 1024


def contar_linhas(caminho: Path) -> int:
    """Conta quebras de linha lendo o arquivo em blocos binários."""
    total = 0
    with caminho.open("rb") as fh:
        while True:
            bloco = fh.read(TAMANHO_BUFFER)
            if not bloco:
                break
            total += bloco.count(b"\n")
    return total


def contar_registros(caminho: Path) -> int:
    """Devolve o nº de registros do arquivo conforme o formato."""
    if caminho.suffix == ".parquet":
        # Lê só o rodapé (metadados), não os dados.
        return pq.ParquetFile(caminho).metadata.num_rows
    if caminho.suffix == ".json":
        # products.json é um array JSON indentado: precisa ser interpretado.
        with caminho.open(encoding="utf-8") as fh:
            return len(json.load(fh))
    return contar_linhas(caminho)


def metricas_arquivos(entrada: Path) -> dict[str, dict[str, Any]]:
    """Tamanho em bytes, MiB e nº de registros de cada arquivo presente."""
    resultado: dict[str, dict[str, Any]] = {}
    for nome in ARQUIVOS:
        caminho = entrada / nome
        if not caminho.exists():
            continue
        tamanho = caminho.stat().st_size
        resultado[nome] = {
            "bytes": tamanho,
            "mib": round(tamanho / 1024**2, 2),
            "registros": contar_registros(caminho),
            "formato": caminho.suffix.lstrip("."),
        }
    return resultado


def metricas_eventos(entrada: Path) -> dict[str, Any]:
    """Métricas de conteúdo dos eventos lendo só as colunas necessárias do Parquet."""
    tabela = pq.read_table(
        entrada / "events.parquet",
        columns=["user_id", "product_id", "event_type", "price", "ts"],
    )
    n = tabela.num_rows

    contagens = {
        item["values"].as_py(): item["counts"].as_py()
        for item in pc.value_counts(tabela["event_type"])
    }
    contagens = dict(sorted(contagens.items()))
    compras = contagens.get("purchase", 0)
    views = contagens.get("view", 0)

    mascara_compra = pc.equal(tabela["event_type"], "purchase")
    receita = pc.sum(pc.filter(tabela["price"], mascara_compra)).as_py() or 0.0

    ts_min = pc.min(tabela["ts"]).as_py()
    ts_max = pc.max(tabela["ts"]).as_py()
    intervalo_s = ts_max - ts_min

    return {
        "total_eventos": n,
        "por_event_type": contagens,
        "pct_por_event_type": {k: round(v / n * 100, 2) for k, v in contagens.items()},
        "usuarios_distintos": pc.count_distinct(tabela["user_id"]).as_py(),
        "user_id_min": pc.min(tabela["user_id"]).as_py(),
        "user_id_max": pc.max(tabela["user_id"]).as_py(),
        "produtos_distintos_em_eventos": pc.count_distinct(tabela["product_id"]).as_py(),
        "taxa_conversao_compra_por_evento_pct": round(compras / n * 100, 2),
        "taxa_conversao_compra_por_view_pct": round(compras / views * 100, 2) if views else None,
        "receita_total": round(receita, 2),
        "eventos_por_usuario_medio": round(n / pc.count_distinct(tabela["user_id"]).as_py(), 1),
        "preco_min": pc.min(tabela["price"]).as_py(),
        "preco_max": pc.max(tabela["price"]).as_py(),
        "ts_min": ts_min,
        "ts_max": ts_max,
        "ts_min_utc": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts_min)),
        "ts_max_utc": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts_max)),
        "intervalo_segundos": intervalo_s,
        "intervalo_dias": round(intervalo_s / 86400, 2),
        "eventos_por_segundo_implicito": round(n / intervalo_s, 6) if intervalo_s else None,
        "eventos_por_dia_implicito": round(n / (intervalo_s / 86400), 1) if intervalo_s else None,
    }


def metricas_produtos(entrada: Path) -> dict[str, Any]:
    """Categorias, marcas e preço do catálogo."""
    tabela = pq.read_table(entrada / "products.parquet")
    return {
        "total_produtos": tabela.num_rows,
        "categorias_distintas": pc.count_distinct(tabela["category"]).as_py(),
        "marcas_distintas": pc.count_distinct(tabela["brand"]).as_py(),
        "titulos_distintos": pc.count_distinct(tabela["title"]).as_py(),
        "preco_min": pc.min(tabela["price"]).as_py(),
        "preco_max": pc.max(tabela["price"]).as_py(),
    }


#: Categoria plausível para cada substantivo do título (critério desta análise,
#: usado só para medir a coerência título x categoria do catálogo).
CATEGORIA_PLAUSIVEL: dict[str, set[str]] = {
    "fone": {"eletronicos"},
    "monitor": {"eletronicos"},
    "livro": {"livros"},
    "panela": {"casa"},
    "cadeira": {"casa"},
    "tenis": {"esporte", "moda"},
    "camiseta": {"esporte", "moda"},
    "mochila": {"esporte", "moda"},
}


def metricas_qualidade(entrada: Path) -> dict[str, Any]:
    """Indicadores de veracidade: duplicatas, nulos, preço e coerência do catálogo."""
    eventos = pq.read_table(entrada / "events.parquet", columns=["event_id", "price"])
    features = pq.read_table(entrada / "features.parquet", columns=["price_ratio"])
    produtos = pq.read_table(entrada / "products.parquet", columns=["category", "brand", "title"])

    nulos_eventos = sum(
        pq.read_table(entrada / "events.parquet").column(c).null_count
        for c in pq.read_schema(entrada / "events.parquet").names
    )
    categorias = produtos["category"].to_pylist()
    marcas = produtos["brand"].to_pylist()
    titulos = produtos["title"].to_pylist()
    incoerentes = 0
    marca_divergente = 0
    for categoria, marca, titulo in zip(categorias, marcas, titulos):
        _, substantivo, marca_titulo = titulo.split(" ")
        if categoria not in CATEGORIA_PLAUSIVEL.get(substantivo, {categoria}):
            incoerentes += 1
        if marca_titulo != marca:
            marca_divergente += 1

    n_produtos = len(titulos)
    return {
        "event_id_distintos": pc.count_distinct(eventos["event_id"]).as_py(),
        "event_id_duplicados": eventos.num_rows - pc.count_distinct(eventos["event_id"]).as_py(),
        "nulos_em_events": nulos_eventos,
        "precos_nao_positivos": pc.sum(pc.less_equal(eventos["price"], 0)).as_py() or 0,
        "price_ratio_min": pc.min(features["price_ratio"]).as_py(),
        "price_ratio_max": pc.max(features["price_ratio"]).as_py(),
        "produtos_titulo_incoerente_com_categoria": incoerentes,
        "pct_produtos_titulo_incoerente": round(incoerentes / n_produtos * 100, 2),
        "produtos_marca_titulo_divergente": marca_divergente,
    }


def metricas_reviews(entrada: Path) -> dict[str, Any]:
    """Distribuição de ``rating`` e textos distintos das reviews (pyarrow.json)."""
    tabela = pj.read_json(entrada / "reviews.jsonl")
    ratings = {
        item["values"].as_py(): item["counts"].as_py()
        for item in pc.value_counts(tabela["rating"])
    }
    return {
        "total_reviews": tabela.num_rows,
        "por_rating": dict(sorted(ratings.items())),
        "textos_distintos": pc.count_distinct(tabela["text"]).as_py(),
        "rating_medio": round(pc.mean(tabela["rating"]).as_py(), 4),
    }


def medir_leitura(entrada: Path) -> dict[str, float]:
    """Compara o tempo de ler o JSONL inteiro com ler 1 coluna do Parquet."""
    inicio = time.perf_counter()
    tabela_json = pj.read_json(entrada / "events.jsonl")
    t_jsonl = time.perf_counter() - inicio
    del tabela_json

    inicio = time.perf_counter()
    pq.read_table(entrada / "events.parquet")
    t_parquet_tudo = time.perf_counter() - inicio

    inicio = time.perf_counter()
    pq.read_table(entrada / "events.parquet", columns=["event_type"])
    t_parquet_coluna = time.perf_counter() - inicio

    return {
        "jsonl_todas_colunas_s": round(t_jsonl, 3),
        "parquet_todas_colunas_s": round(t_parquet_tudo, 3),
        "parquet_coluna_event_type_s": round(t_parquet_coluna, 3),
    }


def conta_hdfs(tamanho_bytes: int) -> dict[str, Any]:
    """Blocos e espaço bruto no HDFS para um arquivo do tamanho dado."""
    blocos = math.ceil(tamanho_bytes / BLOCO_HDFS_BYTES)
    ultimo = tamanho_bytes - (blocos - 1) * BLOCO_HDFS_BYTES
    return {
        "tamanho_bytes": tamanho_bytes,
        "bloco_bytes": BLOCO_HDFS_BYTES,
        "blocos_logicos": blocos,
        "blocos_cheios": blocos - 1 if ultimo < BLOCO_HDFS_BYTES else blocos,
        "ultimo_bloco_bytes": ultimo,
        "replicacao": REPLICACAO_HDFS,
        "replicas_de_bloco": blocos * REPLICACAO_HDFS,
        "espaco_bruto_real_bytes": tamanho_bytes * REPLICACAO_HDFS,
        "espaco_bruto_se_blocos_cheios_bytes": blocos * BLOCO_HDFS_BYTES * REPLICACAO_HDFS,
    }


def calcular(entrada: Path, medir: bool) -> dict[str, Any]:
    """Reúne todas as métricas de um diretório de dados."""
    arquivos = metricas_arquivos(entrada)
    total_bytes = sum(a["bytes"] for a in arquivos.values())
    resultado: dict[str, Any] = {
        "entrada": entrada.as_posix(),
        "arquivos": arquivos,
        "total_bytes": total_bytes,
        "total_mib": round(total_bytes / 1024**2, 2),
        "formatos_distintos": sorted({a["formato"] for a in arquivos.values()}),
        "eventos": metricas_eventos(entrada),
        "produtos": metricas_produtos(entrada),
        "reviews": metricas_reviews(entrada),
        "qualidade": metricas_qualidade(entrada),
    }
    if "events.jsonl" in arquivos and "events.parquet" in arquivos:
        resultado["razao_events_jsonl_sobre_parquet"] = round(
            arquivos["events.jsonl"]["bytes"] / arquivos["events.parquet"]["bytes"], 2
        )
        resultado["bytes_por_evento_jsonl"] = round(
            arquivos["events.jsonl"]["bytes"] / arquivos["events.jsonl"]["registros"], 2
        )
        resultado["bytes_por_evento_parquet"] = round(
            arquivos["events.parquet"]["bytes"] / arquivos["events.parquet"]["registros"], 2
        )
        resultado["hdfs_events_jsonl"] = conta_hdfs(arquivos["events.jsonl"]["bytes"])
    if medir:
        resultado["tempos_leitura"] = medir_leitura(entrada)
    return resultado


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Métricas de fundamentos de Big Data.")
    parser.add_argument("--entrada", type=Path, required=True, help="diretório com os arquivos")
    parser.add_argument("--saida", type=Path, default=None, help="arquivo JSON de saída (opcional)")
    parser.add_argument(
        "--medir-leitura",
        action="store_true",
        help="mede o tempo de leitura JSONL vs. Parquet (carrega o JSONL inteiro)",
    )
    return parser.parse_args()


def main() -> int:
    """Ponto de entrada da linha de comando."""
    args = _parse_args()
    if not args.entrada.is_dir():
        print(f"[metricas] diretório não encontrado: {args.entrada}")
        return 1
    inicio = time.perf_counter()
    resultado = calcular(args.entrada, args.medir_leitura)
    resultado["tempo_calculo_s"] = round(time.perf_counter() - inicio, 2)
    texto = json.dumps(resultado, ensure_ascii=False, indent=2, sort_keys=True)
    print(texto)
    if args.saida is not None:
        args.saida.parent.mkdir(parents=True, exist_ok=True)
        args.saida.write_text(texto + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
