"""Configuração comum dos testes."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))

AMOSTRA = RAIZ / "data" / "amostra"


@pytest.fixture(scope="session")
def amostra() -> Path:
    return AMOSTRA


@pytest.fixture(scope="session", autouse=True)
def _encerrar_spark():
    yield
    from mercadofacil.comum import parar_spark

    parar_spark()
