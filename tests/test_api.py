"""Testes da API HTTP: contrato, erros e requisições concorrentes."""
from __future__ import annotations

import http.client
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Iterator

import pytest

from mercadofacil.estagios import api


@pytest.fixture()
def dados_api(tmp_path: Path) -> Path:
    (tmp_path / "revenue_by_category.csv").write_text(
        "category,revenue\ncasa,10.50\neletronicos,300.00\nmoda,99.90\n", encoding="utf-8"
    )
    (tmp_path / "top_categories.csv").write_text(
        "category,revenue,rank\neletronicos,300.00,1\nmoda,99.90,2\ncasa,10.50,3\n", encoding="utf-8"
    )
    (tmp_path / "dashboard_dataset.csv").write_text(
        "category,revenue,rank,pct_share\neletronicos,300.00,1,73.04\nmoda,99.90,2,24.32\ncasa,10.50,3,2.56\n",
        encoding="utf-8",
    )
    (tmp_path / "pipeline_summary.json").write_text(
        json.dumps({"top_category": "eletronicos", "ml_accuracy": 0.5}), encoding="utf-8"
    )
    return tmp_path


@pytest.fixture()
def servidor(dados_api: Path) -> Iterator[int]:
    srv = api.criar_servidor(dados_api, porta=0, host="127.0.0.1")
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield srv.server_address[1]
    srv.shutdown()
    srv.server_close()


def _req(porta: int, metodo: str, caminho: str) -> tuple[int, Any, str]:
    conexao = http.client.HTTPConnection("127.0.0.1", porta, timeout=5)
    conexao.request(metodo, caminho)
    resposta = conexao.getresponse()
    corpo = resposta.read().decode("utf-8")
    conexao.close()
    return resposta.status, json.loads(corpo) if corpo else None, resposta.getheader("Content-Type", "")


def test_health(servidor: int) -> None:
    status, corpo, tipo = _req(servidor, "GET", "/health")
    assert status == 200 and corpo == {"status": "ok"}
    assert tipo.startswith("application/json")


def test_receita_por_categoria(servidor: int) -> None:
    status, corpo, _ = _req(servidor, "GET", "/receita-por-categoria")
    assert status == 200
    assert corpo == [
        {"category": "casa", "revenue": "10.50"},
        {"category": "eletronicos", "revenue": "300.00"},
        {"category": "moda", "revenue": "99.90"},
    ]


def test_receita_de_uma_categoria(servidor: int) -> None:
    assert _req(servidor, "GET", "/receita-por-categoria/moda")[:2] == (
        200,
        {"category": "moda", "revenue": "99.90"},
    )
    status, corpo, _ = _req(servidor, "GET", "/receita-por-categoria/inexistente")
    assert status == 404 and "erro" in corpo


def test_top_categorias(servidor: int) -> None:
    status, corpo, _ = _req(servidor, "GET", "/top-categorias")
    assert status == 200
    assert corpo[0] == {"category": "eletronicos", "revenue": "300.00", "rank": 1, "pct_share": "73.04"}
    assert [c["rank"] for c in corpo] == [1, 2, 3]


def test_resumo(servidor: int) -> None:
    assert _req(servidor, "GET", "/resumo")[:2] == (200, {"ml_accuracy": 0.5, "top_category": "eletronicos"})


def test_chaves_ordenadas_no_json(servidor: int) -> None:
    conexao = http.client.HTTPConnection("127.0.0.1", servidor, timeout=5)
    conexao.request("GET", "/top-categorias")
    bruto = conexao.getresponse().read().decode("utf-8")
    assert bruto.index('"category"') < bruto.index('"pct_share"') < bruto.index('"rank"') < bruto.index('"revenue"')


@pytest.mark.parametrize("caminho", ["/", "/nada", "/health/extra"])
def test_404(servidor: int, caminho: str) -> None:
    status, corpo, _ = _req(servidor, "GET", caminho)
    assert status == 404 and "erro" in corpo


@pytest.mark.parametrize("metodo", ["POST", "PUT", "DELETE", "PATCH"])
def test_405(servidor: int, metodo: str) -> None:
    status, corpo, _ = _req(servidor, metodo, "/health")
    assert status == 405 and "erro" in corpo


def test_requisicoes_concorrentes(servidor: int) -> None:
    caminhos = ["/health", "/resumo", "/top-categorias", "/receita-por-categoria"] * 25
    with ThreadPoolExecutor(max_workers=20) as pool:
        status = list(pool.map(lambda c: _req(servidor, "GET", c)[0], caminhos))
    assert status == [200] * len(caminhos)


def test_arquivo_ausente(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        api.Dados(tmp_path)
