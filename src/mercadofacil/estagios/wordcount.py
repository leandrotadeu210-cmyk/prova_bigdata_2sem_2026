"""Estágio `wordcount`: contagem de palavras no paradigma MapReduce (Hadoop).

As fases do MapReduce ficam explícitas, como num job Hadoop:

1. **split**     - o arquivo é dividido em *input splits* (o papel dos blocos do HDFS);
2. **map**       - cada mapper emite pares ``(palavra, 1)`` para as linhas do seu split;
3. **combine**   - agregação local na saída de cada mapper (reduz o tráfego do shuffle);
4. **partition** - cada par vai para um reducer por ``hash(palavra) % R``;
5. **shuffle/sort** - cada reducer recebe os pares do seu particionamento,
   ordenados e agrupados por chave;
6. **reduce**    - soma os valores de cada chave.

Os mappers rodam em paralelo num pool de processos (um "nó" por processo),
sem estado compartilhado: só se comunicam pelos pares emitidos.
"""
from __future__ import annotations

import logging
import zlib
from concurrent.futures import ProcessPoolExecutor
from itertools import groupby
from operator import itemgetter
from pathlib import Path
from typing import Iterable, Iterator

from mercadofacil.comum import escrever_csv, resolver_arquivo

log = logging.getLogger("mercadofacil.wordcount")

Par = tuple[str, int]

#: Linhas por split. No HDFS o split seria um bloco de 128 MB.
LINHAS_POR_SPLIT = 50_000
#: Número de reducers (partições de saída do map).
NUM_REDUCERS = 4
#: Acima deste número de splits os mappers rodam em processos separados.
MIN_SPLITS_PARALELO = 2


# --- 1. split ---------------------------------------------------------------


def dividir_em_splits(caminho: Path, linhas_por_split: int = LINHAS_POR_SPLIT) -> list[list[str]]:
    """Divide o arquivo de entrada em splits de tamanho fixo."""
    splits: list[list[str]] = []
    atual: list[str] = []
    with caminho.open("r", encoding="utf-8") as fh:
        for linha in fh:
            atual.append(linha)
            if len(atual) >= linhas_por_split:
                splits.append(atual)
                atual = []
    if atual:
        splits.append(atual)
    return splits


# --- 2. map -----------------------------------------------------------------


def mapper(linha: str) -> Iterator[Par]:
    """Emite (palavra, 1) para cada token separado por espaço em branco."""
    for palavra in linha.split():
        yield palavra, 1


# --- 3. combine -------------------------------------------------------------


def combiner(pares: Iterable[Par]) -> list[Par]:
    """Soma local por palavra (mesma função do reducer, aplicada no mapper)."""
    parcial: dict[str, int] = {}
    for palavra, valor in pares:
        parcial[palavra] = parcial.get(palavra, 0) + valor
    return list(parcial.items())


def tarefa_map(split: list[str]) -> list[Par]:
    """Tarefa de map completa de um split: map + combine."""
    return combiner(par for linha in split for par in mapper(linha))


# --- 4. partition -----------------------------------------------------------


def particionador(palavra: str, num_reducers: int = NUM_REDUCERS) -> int:
    """Hash determinístico (crc32) da chave, como o HashPartitioner do Hadoop."""
    return zlib.crc32(palavra.encode("utf-8")) % num_reducers


# --- 5. shuffle / sort ------------------------------------------------------


def shuffle_sort(saidas_map: list[list[Par]], num_reducers: int = NUM_REDUCERS) -> list[list[tuple[str, list[int]]]]:
    """Distribui os pares para os reducers e agrupa por chave ordenada."""
    particoes: list[list[Par]] = [[] for _ in range(num_reducers)]
    for saida in saidas_map:
        for palavra, valor in saida:
            particoes[particionador(palavra, num_reducers)].append((palavra, valor))

    agrupado: list[list[tuple[str, list[int]]]] = []
    for particao in particoes:
        particao.sort(key=itemgetter(0))
        agrupado.append(
            [(chave, [v for _, v in grupo]) for chave, grupo in groupby(particao, key=itemgetter(0))]
        )
    return agrupado


# --- 6. reduce --------------------------------------------------------------


def reducer(palavra: str, valores: list[int]) -> Par:
    """Soma as ocorrências de uma palavra."""
    return palavra, sum(valores)


def tarefa_reduce(grupos: list[tuple[str, list[int]]]) -> list[Par]:
    """Tarefa de reduce de uma partição."""
    return [reducer(chave, valores) for chave, valores in grupos]


# --- job --------------------------------------------------------------------


def contar_palavras(caminho: Path, linhas_por_split: int = LINHAS_POR_SPLIT) -> list[Par]:
    """Executa o job MapReduce e devolve [(palavra, contagem)] ordenado."""
    splits = dividir_em_splits(caminho, linhas_por_split)
    log.info("map: %d split(s), %d reducer(s)", len(splits), NUM_REDUCERS)

    if len(splits) >= MIN_SPLITS_PARALELO:
        with ProcessPoolExecutor() as pool:
            saidas_map = list(pool.map(tarefa_map, splits))
    else:
        saidas_map = [tarefa_map(s) for s in splits]

    particoes = shuffle_sort(saidas_map)
    resultado = [par for particao in particoes for par in tarefa_reduce(particao)]
    # Ordenação final do contrato: count decrescente, depois word crescente.
    resultado.sort(key=lambda par: (-par[1], par[0]))
    return resultado


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "titles.txt")
    escrever_csv(saida, ["word", "count"], contar_palavras(caminho))
