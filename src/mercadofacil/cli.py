"""Linha de comando: despacha cada estágio para o seu módulo.

Contrato: código 0 em sucesso; diferente de 0 em estágio desconhecido,
entrada inexistente ou falha de execução.
"""
from __future__ import annotations

import argparse
import importlib
import logging
import sys
from pathlib import Path
from typing import Sequence

from mercadofacil import ESTAGIOS

log = logging.getLogger("mercadofacil")


class ErroEntrada(Exception):
    """Entrada inválida ou inexistente."""


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run.sh",
        description="Estágios do pipeline de dados da MercadoFacil.",
    )
    parser.add_argument("estagio", help=f"um de: {', '.join(ESTAGIOS)}")
    parser.add_argument("--input", required=True, type=Path, help="arquivo ou diretório de entrada")
    parser.add_argument("--output", type=Path, default=None, help="arquivo de saída")
    parser.add_argument("--port", type=int, default=8000, help="porta da API (padrão 8000)")
    parser.add_argument(
        "--artefatos",
        type=Path,
        default=None,
        help="(pipeline) diretório onde guardar as saídas intermediárias",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s] %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    args = _parser().parse_args(argv)

    if args.estagio not in ESTAGIOS:
        log.error("estágio desconhecido: %s (válidos: %s)", args.estagio, ", ".join(ESTAGIOS))
        return 2
    if not args.input.exists():
        log.error("entrada inexistente: %s", args.input)
        return 2
    if args.estagio != "api" and args.output is None:
        log.error("o estágio %s exige --output", args.estagio)
        return 2

    modulo = importlib.import_module(f"mercadofacil.estagios.{args.estagio}")
    try:
        if args.estagio == "api":
            modulo.executar(args.input.resolve(), porta=args.port)
        elif args.estagio == "pipeline":
            modulo.executar(args.input.resolve(), args.output.resolve(), artefatos=args.artefatos)
        else:
            modulo.executar(args.input.resolve(), args.output.resolve())
    except Exception:  # noqa: BLE001 - qualquer falha vira código != 0
        log.exception("falha no estágio %s", args.estagio)
        return 1
    finally:
        from mercadofacil.comum import parar_spark

        parar_spark()

    if args.estagio != "api":
        log.info("estágio %s concluído: %s", args.estagio, args.output)
    return 0
