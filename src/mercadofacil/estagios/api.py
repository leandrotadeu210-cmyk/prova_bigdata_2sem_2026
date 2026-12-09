"""Estágio `api`: serviço HTTP de consulta aos resultados do pipeline.

Servidor `ThreadingHTTPServer` da biblioteca padrão: um processo próprio,
uma thread por conexão (requisições concorrentes), escutando em `0.0.0.0`.
Os arquivos são lidos uma vez na inicialização e mantidos em memória como
estruturas imutáveis; a API só consulta, nunca escreve.
"""
from __future__ import annotations

import json
import logging
import signal
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from mercadofacil.comum import formatar_2casas, ler_csv

log = logging.getLogger("mercadofacil.api")

ARQUIVOS = (
    "revenue_by_category.csv",
    "top_categories.csv",
    "dashboard_dataset.csv",
    "pipeline_summary.json",
)
PREFIXO_CATEGORIA = "/receita-por-categoria/"


class Dados:
    """Resultados do pipeline carregados em memória (somente leitura)."""

    def __init__(self, diretorio: Path) -> None:
        faltando = [a for a in ARQUIVOS if not (diretorio / a).exists()]
        if faltando:
            raise FileNotFoundError(f"arquivos ausentes em {diretorio}: {faltando}")

        receitas = [
            {"category": linha["category"], "revenue": formatar_2casas(float(linha["revenue"]))}
            for linha in ler_csv(diretorio / "revenue_by_category.csv")
        ]
        self.receitas: list[dict[str, str]] = sorted(receitas, key=lambda r: r["category"])
        self.receita_por_nome: dict[str, dict[str, str]] = {r["category"]: r for r in self.receitas}

        top = [
            {
                "category": linha["category"],
                "revenue": formatar_2casas(float(linha["revenue"])),
                "rank": int(linha["rank"]),
                "pct_share": formatar_2casas(float(linha["pct_share"])),
            }
            for linha in ler_csv(diretorio / "dashboard_dataset.csv")
        ]
        self.top: list[dict[str, Any]] = sorted(top, key=lambda r: r["rank"])

        texto = (diretorio / "pipeline_summary.json").read_text(encoding="utf-8")
        self.resumo: Any = json.loads(texto)


def criar_handler(dados: Dados) -> type[BaseHTTPRequestHandler]:
    """Cria a classe de handler com acesso aos dados carregados."""

    class Handler(BaseHTTPRequestHandler):
        server_version = "MercadoFacilAPI/1.0"
        protocol_version = "HTTP/1.1"

        # --- utilitários ---------------------------------------------------
        def _responder(self, status: int, corpo: Any, extra: dict[str, str] | None = None) -> None:
            dados_json = json.dumps(corpo, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(dados_json)))
            for chave, valor in (extra or {}).items():
                self.send_header(chave, valor)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(dados_json)

        def _caminho(self) -> str:
            caminho = urlsplit(self.path).path
            if len(caminho) > 1 and caminho.endswith("/"):
                caminho = caminho.rstrip("/")
            return caminho

        def _rota_existe(self, caminho: str) -> bool:
            return caminho in ("/health", "/receita-por-categoria", "/top-categorias", "/resumo") or (
                caminho.startswith(PREFIXO_CATEGORIA) and len(caminho) > len(PREFIXO_CATEGORIA)
            )

        # --- GET -----------------------------------------------------------
        def do_GET(self) -> None:  # noqa: N802 - nome exigido pela stdlib
            caminho = self._caminho()
            if caminho == "/health":
                self._responder(HTTPStatus.OK, {"status": "ok"})
            elif caminho == "/receita-por-categoria":
                self._responder(HTTPStatus.OK, dados.receitas)
            elif caminho.startswith(PREFIXO_CATEGORIA) and self._rota_existe(caminho):
                categoria = unquote(caminho[len(PREFIXO_CATEGORIA):])
                item = dados.receita_por_nome.get(categoria)
                if item is None:
                    self._responder(
                        HTTPStatus.NOT_FOUND, {"erro": f"categoria não encontrada: {categoria}"}
                    )
                else:
                    self._responder(HTTPStatus.OK, item)
            elif caminho == "/top-categorias":
                self._responder(HTTPStatus.OK, dados.top)
            elif caminho == "/resumo":
                self._responder(HTTPStatus.OK, dados.resumo)
            else:
                self._responder(HTTPStatus.NOT_FOUND, {"erro": f"caminho não encontrado: {caminho}"})

        # --- demais métodos ------------------------------------------------
        def _metodo_nao_permitido(self) -> None:
            # Descarta o corpo enviado para manter a conexão consistente.
            tamanho = int(self.headers.get("Content-Length") or 0)
            if tamanho:
                self.rfile.read(tamanho)
            caminho = self._caminho()
            if self._rota_existe(caminho):
                self._responder(
                    HTTPStatus.METHOD_NOT_ALLOWED,
                    {"erro": f"método {self.command} não permitido em {caminho}"},
                    {"Allow": "GET"},
                )
            else:
                self._responder(HTTPStatus.NOT_FOUND, {"erro": f"caminho não encontrado: {caminho}"})

        do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = do_OPTIONS = _metodo_nao_permitido  # noqa: N815

        def log_message(self, formato: str, *args: Any) -> None:
            log.info("%s %s", self.address_string(), formato % args)

    return Handler


def criar_servidor(diretorio: Path, porta: int, host: str = "0.0.0.0") -> ThreadingHTTPServer:
    """Carrega os dados e cria o servidor (sem iniciar o laço)."""
    dados = Dados(diretorio)
    servidor = ThreadingHTTPServer((host, porta), criar_handler(dados))
    servidor.daemon_threads = True
    return servidor


def executar(entrada: Path, porta: int = 8000) -> None:
    if not entrada.is_dir():
        raise NotADirectoryError(f"o estágio api espera um diretório: {entrada}")
    servidor = criar_servidor(entrada, porta)

    def _encerrar(signum: int, _frame: Any) -> None:
        log.info("sinal %s recebido, encerrando a API", signum)
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _encerrar)
    log.info("API escutando em http://0.0.0.0:%d (dados de %s)", porta, entrada)
    print(f"API pronta em http://0.0.0.0:{porta}", file=sys.stderr, flush=True)
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        servidor.server_close()
        log.info("API encerrada")
