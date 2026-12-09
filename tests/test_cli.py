"""Testes da Interface de Execução (`run.sh`): códigos de saída."""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
RUN = RAIZ / "run.sh"

BASH = shutil.which("bash")
# No Windows, `bash` pode ser o do WSL (System32), que não enxerga o Python local.
_BASH_WSL = BASH is not None and "system32" in BASH.lower()

pytestmark = pytest.mark.skipif(BASH is None or _BASH_WSL, reason="bash POSIX indisponível")


def _rodar(*args: str, cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run([BASH, str(RUN), *args], cwd=cwd, capture_output=True, text=True, timeout=300)


def test_estagio_desconhecido(tmp_path: Path) -> None:
    r = _rodar("xpto", "--input", str(RAIZ / "data/amostra"), "--output", str(tmp_path / "x"), cwd=tmp_path)
    assert r.returncode != 0


def test_entrada_inexistente(tmp_path: Path) -> None:
    r = _rodar("nlp", "--input", str(tmp_path / "nao_existe.jsonl"), "--output", str(tmp_path / "s.csv"), cwd=tmp_path)
    assert r.returncode != 0


def test_entrada_invalida_falha(tmp_path: Path) -> None:
    ruim = tmp_path / "reviews.jsonl"
    ruim.write_text("isto não é json\n", encoding="utf-8")
    r = _rodar("nlp", "--input", str(ruim), "--output", str(tmp_path / "s.csv"), cwd=tmp_path)
    assert r.returncode != 0


def test_sucesso_de_outro_diretorio(tmp_path: Path) -> None:
    saida = tmp_path / "sentiment.csv"
    r = _rodar("nlp", "--input", str(RAIZ / "data/amostra/reviews.jsonl"), "--output", str(saida), cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    assert saida.read_text(encoding="utf-8").startswith("review_id,tokens,sentiment\n")
