"""Estágio `nosql`: catálogo modelado como **coleção de documentos**.

Cada produto é um documento autocontido (estilo MongoDB): `_id = product_id`
e os demais atributos no próprio documento. A contagem por categoria é uma
consulta de agregação (`$group` + `$sort`) executada pela coleção.

Também implementa o *parser* e o *printer* do catálogo, com a propriedade
`parse(print(parse(x))) == parse(x)`.
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any, Iterable

from mercadofacil.comum import escrever_json, resolver_arquivo

#: Ordem canônica dos campos de um produto.
CAMPOS: tuple[str, ...] = ("product_id", "category", "brand", "price", "title")


# ---------------------------------------------------------------------------
# Parser e printer
# ---------------------------------------------------------------------------


def _normalizar(bruto: dict[str, Any]) -> dict[str, Any]:
    """Normaliza tipos e ordem de campos de um produto."""
    faltando = [c for c in CAMPOS if c not in bruto]
    if faltando:
        raise ValueError(f"produto sem campos obrigatórios: {faltando}")
    return {
        "product_id": int(bruto["product_id"]),
        "category": str(bruto["category"]),
        "brand": str(bruto["brand"]),
        "price": float(bruto["price"]),
        "title": str(bruto["title"]),
    }


def parse(texto: str) -> list[dict[str, Any]]:
    """Lê o catálogo (array JSON) e normaliza cada produto.

    `product_id` vira `int`, `price` vira `float`, e a ordem dos campos fica
    `product_id, category, brand, price, title`.
    """
    dados = json.loads(texto)
    if not isinstance(dados, list):
        raise ValueError("o catálogo deve ser um array JSON")
    return [_normalizar(item) for item in dados]


def print_catalogo(produtos: Iterable[dict[str, Any]]) -> str:
    """Serializa o catálogo como array JSON, preservando a ordem dos campos."""
    ordenados = [{c: p[c] for c in CAMPOS} for p in produtos]
    return json.dumps(ordenados, ensure_ascii=False, indent=2) + "\n"


# ---------------------------------------------------------------------------
# Banco de documentos em memória
# ---------------------------------------------------------------------------


def _valor(documento: dict[str, Any], expressao: Any) -> Any:
    """Resolve `"$campo"` para o valor do campo; literais passam direto."""
    if isinstance(expressao, str) and expressao.startswith("$"):
        return documento.get(expressao[1:])
    return expressao


class ColecaoDocumentos:
    """Coleção de documentos indexada por `_id`, com `find` e `aggregate`."""

    def __init__(self, nome: str) -> None:
        self.nome = nome
        self._documentos: dict[Any, dict[str, Any]] = {}

    def insert_many(self, documentos: Iterable[dict[str, Any]], chave: str) -> int:
        """Insere (ou substitui, como upsert) documentos usando `chave` como `_id`."""
        total = 0
        for doc in documentos:
            novo = {"_id": doc[chave], **copy.deepcopy(doc)}
            self._documentos[novo["_id"]] = novo
            total += 1
        return total

    def count_documents(self, filtro: dict[str, Any] | None = None) -> int:
        return len(self.find(filtro))

    def find(self, filtro: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Filtro por igualdade de campos (subconjunto do `find` do MongoDB)."""
        filtro = filtro or {}
        return [
            copy.deepcopy(d)
            for d in self._documentos.values()
            if all(d.get(campo) == valor for campo, valor in filtro.items())
        ]

    def aggregate(self, pipeline: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Executa um pipeline de agregação com `$match`, `$group` e `$sort`."""
        docs = [copy.deepcopy(d) for d in self._documentos.values()]
        for estagio in pipeline:
            (operador, especificacao), = estagio.items()
            if operador == "$match":
                docs = [d for d in docs if all(d.get(k) == v for k, v in especificacao.items())]
            elif operador == "$group":
                docs = self._agrupar(docs, especificacao)
            elif operador == "$sort":
                for campo, direcao in reversed(list(especificacao.items())):
                    docs.sort(key=lambda d, c=campo: d.get(c), reverse=direcao < 0)
            else:
                raise ValueError(f"operador de agregação não suportado: {operador}")
        return docs

    @staticmethod
    def _agrupar(docs: list[dict[str, Any]], especificacao: dict[str, Any]) -> list[dict[str, Any]]:
        grupos: dict[Any, dict[str, Any]] = {}
        acumuladores = {k: v for k, v in especificacao.items() if k != "_id"}
        for doc in docs:
            chave = _valor(doc, especificacao["_id"])
            grupo = grupos.setdefault(chave, {"_id": chave, **{k: 0 for k in acumuladores}})
            for campo, acumulador in acumuladores.items():
                (op, expressao), = acumulador.items()
                if op != "$sum":
                    raise ValueError(f"acumulador não suportado: {op}")
                grupo[campo] += _valor(doc, expressao)
        return list(grupos.values())


def produtos_por_categoria(produtos: list[dict[str, Any]]) -> dict[str, int]:
    """Carrega o catálogo na coleção e conta produtos por categoria via agregação."""
    catalogo = ColecaoDocumentos("products")
    catalogo.insert_many(produtos, chave="product_id")
    resultado = catalogo.aggregate(
        [
            {"$group": {"_id": "$category", "quantidade": {"$sum": 1}}},
            {"$sort": {"_id": 1}},
        ]
    )
    return {doc["_id"]: doc["quantidade"] for doc in resultado}


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "products.json")
    produtos = parse(caminho.read_text(encoding="utf-8"))
    escrever_json(saida, produtos_por_categoria(produtos))
