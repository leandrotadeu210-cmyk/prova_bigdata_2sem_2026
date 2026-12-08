"""Estágio `ml`: árvore de decisão prevendo se o evento converte em compra.

Configuração fixada pelo enunciado (para reprodutibilidade): features
`price, price_ratio, user_bucket`, rótulo `converteu`, `train_test_split`
com `test_size=0.3, random_state=42, shuffle=True` e
`DecisionTreeClassifier(random_state=42)`.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

from mercadofacil.comum import escrever_json, resolver_arquivo

FEATURES: list[str] = ["price", "price_ratio", "user_bucket"]
ROTULO = "converteu"


def treinar_e_avaliar(caminho: Path) -> float:
    """Treina o modelo e devolve a acurácia no teste, com `round(x, 4)`."""
    dados = pd.read_parquet(caminho)
    X = dados[FEATURES]
    y = dados[ROTULO]
    X_treino, X_teste, y_treino, y_teste = train_test_split(
        X, y, test_size=0.3, random_state=42, shuffle=True
    )
    modelo = DecisionTreeClassifier(random_state=42)
    modelo.fit(X_treino, y_treino)
    return round(float(accuracy_score(y_teste, modelo.predict(X_teste))), 4)


def executar(entrada: Path, saida: Path) -> None:
    caminho = resolver_arquivo(entrada, "features.parquet")
    escrever_json(saida, {"accuracy": treinar_e_avaliar(caminho)})
