"""Desenho da arquitetura da plataforma de dados da MercadoFacil.

Fonte editável de ``docs/img/arquitetura.png``. Para regenerar a imagem,
a partir da raiz do repositório::

    python docs/img/arquitetura.py

Depende apenas de ``matplotlib`` (ferramenta de documentação; não faz parte do
``requirements.txt`` do pipeline). As coordenadas estão numa grade de
120 x 80 unidades (1 unidade = 0,1 polegada).
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch, Patch  # noqa: E402

# Paleta por ambiente (fundo da faixa, borda/realce, fundo das caixas).
CORES = {
    "origem": ("#f1f1f1", "#6b6b6b", "#ffffff"),
    "local": ("#e6f0fb", "#1f5fa8", "#ffffff"),
    "nuvem": ("#fff2e0", "#c26a00", "#ffffff"),
    "consumo": ("#e8f5ea", "#2e7d32", "#ffffff"),
}
COR_TEXTO = "#1d1d1d"
COR_SETA = "#333333"

SAIDA = Path(__file__).with_suffix(".png")


def faixa(ax: plt.Axes, x: float, y: float, w: float, h: float, ambiente: str, titulo: str) -> None:
    """Desenha a faixa (camada) de um ambiente com o título no topo."""
    fundo, borda, _ = CORES[ambiente]
    ax.add_patch(
        FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0,rounding_size=1.2",
            facecolor=fundo, edgecolor=borda, linewidth=1.6,
        )
    )
    ax.text(x + 1, y + h - 1.2, titulo, ha="left", va="top", fontsize=9.5,
            fontweight="bold", color=borda)


def caixa(
    ax: plt.Axes,
    x: float,
    y: float,
    w: float,
    h: float,
    ambiente: str,
    titulo: str,
    detalhe: str = "",
    tracejada: bool = False,
    tam: float = 7.5,
) -> tuple[float, float, float, float]:
    """Desenha um componente; devolve (x, y, w, h) para ancorar setas."""
    _, borda, fundo = CORES[ambiente]
    ax.add_patch(
        FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0,rounding_size=0.6",
            facecolor=fundo, edgecolor=borda,
            linewidth=1.3, linestyle="--" if tracejada else "-",
        )
    )
    cx = x + w / 2
    if detalhe:
        ax.text(cx, y + h - 0.9, titulo, ha="center", va="top", fontsize=tam,
                fontweight="bold", color=COR_TEXTO)
        ax.text(cx, y + h - 2.9, detalhe, ha="center", va="top", fontsize=tam - 1,
                color=COR_TEXTO, linespacing=1.25)
    else:
        ax.text(cx, y + h / 2, titulo, ha="center", va="center", fontsize=tam,
                fontweight="bold", color=COR_TEXTO)
    return (x, y, w, h)


def seta(
    ax: plt.Axes,
    origem: tuple[float, float],
    destino: tuple[float, float],
    rotulo: str = "",
    tracejada: bool = False,
    curva: float = 0.0,
    cor: str = COR_SETA,
    pos_rotulo: tuple[float, float] | None = None,
) -> None:
    """Seta de fluxo de dados (contínua) ou de provisionamento (tracejada)."""
    ax.annotate(
        "", xy=destino, xytext=origem,
        arrowprops=dict(
            arrowstyle="-|>", color=cor, lw=1.3, mutation_scale=11,
            linestyle="--" if tracejada else "-",
            connectionstyle=f"arc3,rad={curva}",
            shrinkA=1, shrinkB=1,
        ),
    )
    if rotulo:
        px, py = pos_rotulo or ((origem[0] + destino[0]) / 2, (origem[1] + destino[1]) / 2 + 0.8)
        ax.text(px, py, rotulo, ha="center", va="bottom", fontsize=6.5, color=cor,
                style="italic",
                bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none", alpha=0.85))


def direita(c: tuple[float, float, float, float]) -> tuple[float, float]:
    """Ponto médio da borda direita da caixa."""
    return (c[0] + c[2], c[1] + c[3] / 2)


def esquerda(c: tuple[float, float, float, float]) -> tuple[float, float]:
    """Ponto médio da borda esquerda da caixa."""
    return (c[0], c[1] + c[3] / 2)


def topo(c: tuple[float, float, float, float]) -> tuple[float, float]:
    """Ponto médio da borda superior da caixa."""
    return (c[0] + c[2] / 2, c[1] + c[3])


def base(c: tuple[float, float, float, float]) -> tuple[float, float]:
    """Ponto médio da borda inferior da caixa."""
    return (c[0] + c[2] / 2, c[1])


def desenhar() -> plt.Figure:
    """Monta a figura completa da arquitetura."""
    fig, ax = plt.subplots(figsize=(12, 8))
    ax.set_xlim(0, 120)
    ax.set_ylim(0, 80)
    ax.axis("off")

    ax.text(1, 78.6, "MercadoFacil: arquitetura da plataforma de dados (origem → processamento → consumo)",
            ha="left", va="top", fontsize=12.5, fontweight="bold", color=COR_TEXTO)

    # ------------------------------------------------------------------ faixas
    faixa(ax, 0.5, 2, 18, 72.5, "origem", "1. ORIGEM")
    faixa(ax, 20, 39, 77, 35.5, "local", "2. LOCAL: container Docker (Python 3.10 + JDK 17, sem rede, sem AWS)")
    faixa(ax, 20, 2, 77, 35.5, "nuvem", "3. NUVEM: AWS Academy Learner Lab (us-east-1, LabRole)")
    faixa(ax, 98.5, 2, 21, 72.5, "consumo", "4. CONSUMO")

    # ------------------------------------------------------------------ origem
    gerador = caixa(ax, 2, 62, 15, 8, "origem", "gerar_dados.py",
                    "determinístico\n(--seed 42, --volume)")
    formatos = caixa(ax, 2, 35, 15, 17, "origem", "7 arquivos, 4 formatos",
                     "events.jsonl\nevents.parquet\nproducts.json\nproducts.parquet\n"
                     "reviews.jsonl\nfeatures.parquet\ntitles.txt")
    amostra = caixa(ax, 2, 56, 15, 4.5, "origem", "data/amostra/ (60 eventos)", tam=6.8)
    escala = caixa(ax, 2, 20, 15, 8, "origem", "aws-lab/data/escala/",
                   "5 M eventos, 938 MiB\nnão versionado (.gitignore)", tam=7)
    seta(ax, base(gerador), topo(amostra))
    ax.plot([2.0, 1.4, 1.4], [66, 66, 24], color=COR_SETA, lw=1.3)
    seta(ax, (1.4, 24), esquerda(escala))
    ax.text(9.5, 31.5, "mesmo schema nos dois modos", ha="center", fontsize=6.3,
            style="italic", color=COR_TEXTO)

    # ------------------------------------------------------------------ local
    run_sh = caixa(ax, 22, 52, 9, 9, "local", "run.sh",
                   "<estagio>\n--input\n--output")
    estagios = [
        ("wordcount", "MapReduce explícito"),
        ("stream", "Structured Streaming"),
        ("nosql", "documentos + $group"),
        ("rdd", "Spark RDD"),
        ("sql", "Spark SQL"),
        ("ml", "scikit-learn"),
        ("nlp", "léxico de sentimento"),
        ("dw", "top 5 categorias"),
        ("viz", "pct_share"),
    ]
    larg, alt = 11.5, 5.4
    xs = (34, 46.5, 59)
    ys = (60.5, 54.3, 48.1)
    caixas_est = {}
    for i, (nome, det) in enumerate(estagios):
        x = xs[i % 3]
        y = ys[i // 3]
        caixas_est[nome] = caixa(ax, x, y, larg, alt, "local", nome, det, tam=7.3)
    ax.text(52.25, 67.4, "estágios (cada um executável isoladamente)", ha="center",
            fontsize=6.8, style="italic", color=CORES["local"][1])
    pipeline = caixa(ax, 34, 40.5, 36.5, 5.8, "local", "pipeline",
                     "encadeia os 9 estágios → pipeline_summary.json", tam=7.3)
    seta(ax, direita(run_sh), (34, 56.9))
    seta(ax, (28, 52), (34, 43.4), curva=0.25)

    saidas = caixa(ax, 74, 55, 21, 13.5, "local", "Saídas (arquivo único cada)",
                   "revenue_by_category.csv\ntop_categories.csv\ndashboard_dataset.csv\n"
                   "pipeline_summary.json\n(+ wordcount.csv, ml_metrics.json ...)", tam=7.3)
    api = caixa(ax, 74, 40.5, 21, 12, "local", "API HTTP local (:8000)",
                "./run.sh api --input <dir>\nThreadingHTTPServer, só leitura\n"
                "/health  /receita-por-categoria\n/top-categorias  /resumo", tam=7.3)
    seta(ax, (70.5, 58), (74, 60))
    seta(ax, direita(pipeline), (74, 56))
    seta(ax, base(saidas), topo(api), "lê na inicialização", pos_rotulo=(89.5, 53.2))
    seta(ax, direita(amostra), esquerda(run_sh), "--input", curva=-0.15,
         pos_rotulo=(26.5, 61.6))

    # ------------------------------------------------------------------ nuvem
    terraform = caixa(ax, 22, 25, 12.5, 8, "nuvem", "Terraform",
                      "provider aws 5.31.0\napply / destroy\nvars: LabRole, bucket",
                      tracejada=True, tam=7.3)
    ax.add_patch(
        FancyBboxPatch((37, 4), 18, 28.5, boxstyle="round,pad=0,rounding_size=0.8",
                       facecolor="#fde3bf", edgecolor=CORES["nuvem"][1], linewidth=1.3)
    )
    ax.text(46, 31.8, "S3 bucket privado", ha="center", va="top", fontsize=7.5,
            fontweight="bold", color=COR_TEXTO)
    ax.text(46, 29.8, "(via CloudFormation)", ha="center", va="top", fontsize=6.5,
            color=COR_TEXTO)
    raw = caixa(ax, 39, 22.5, 14, 5.5, "nuvem", "raw/", "arquivos sem alteração", tam=7.3)
    silver = caixa(ax, 39, 16.5, 14, 5.5, "nuvem", "silver/", "Parquet tipado e validado", tam=7.3)
    quarentena = caixa(ax, 39, 10.5, 14, 5, "nuvem", "quarentena/", "rejeitados + motivo", tam=7.3)
    gold = caixa(ax, 39, 5, 14, 4.8, "nuvem", "gold/", "tabelas de negócio", tam=7.3)

    glue = caixa(ax, 59, 14, 13, 12, "nuvem", "Glue Job",
                 "glueetl, Glue 4.0\nPySpark\nvalida → silver\nagrega → gold", tam=7.3)
    seta(ax, direita(raw), (59, 24))
    seta(ax, (59, 20), direita(silver))
    seta(ax, (59, 17), direita(quarentena))
    seta(ax, (62, 14), direita(gold), curva=-0.2)

    crawler = caixa(ax, 75, 5, 10, 6.5, "nuvem", "Glue Crawler", "lê a gold", tam=7.3)
    catalogo = caixa(ax, 75, 16, 10, 8, "nuvem", "Data Catalog", "banco + tabelas\n(schema)", tam=7.3)
    athena = caixa(ax, 87, 16, 8.5, 8, "nuvem", "Athena", "SQL sobre a\ngold (Parquet\nno S3)", tam=7.3)
    seta(ax, (53, 7.0), esquerda(crawler))
    seta(ax, topo(crawler), base(catalogo))
    seta(ax, direita(catalogo), esquerda(athena))

    # Provisionamento (tracejado).
    laranja = CORES["nuvem"][1]
    seta(ax, (34.5, 29), (37, 29), tracejada=True, cor=laranja)
    ax.plot([28.25, 28.25, 80], [33, 33.9, 33.9], color=laranja, lw=1.3, ls="--")
    seta(ax, (65.5, 33.9), topo(glue), tracejada=True, cor=laranja)
    seta(ax, (80, 33.9), topo(catalogo), tracejada=True, cor=laranja)
    ax.text(88.5, 33.9, "provisiona bucket,\njob, crawler e banco", ha="center", va="center",
            fontsize=6.5, style="italic", color=laranja)

    # Upload origem → raw.
    seta(ax, (17, 24), (39, 24), "aws s3 cp (sem alteração)", pos_rotulo=(27.8, 20.6))

    # ------------------------------------------------------------------ consumo
    dashboard = caixa(ax, 100, 57, 18, 11, "consumo", "Dashboard",
                      "gráficos PNG em docs/img/\n(dashboard_dataset.csv)", tam=7.3)
    clientes = caixa(ax, 100, 41, 18, 11, "consumo", "Clientes da API",
                     "requisições HTTP GET\nrespostas JSON\n(curl, navegador,\noutras equipes, testes)",
                     tam=7.3)
    analistas = caixa(ax, 100, 15, 18, 9, "consumo", "Analistas",
                      "consultas SQL\nno console do Athena", tam=7.3)
    seta(ax, direita(saidas), esquerda(dashboard))
    seta(ax, esquerda(clientes), direita(api))
    seta(ax, (95.5, 20), (100, 20))

    # ------------------------------------------------------------------ legenda
    legenda = [
        Patch(facecolor=CORES["origem"][0], edgecolor=CORES["origem"][1], label="Origem dos dados"),
        Patch(facecolor=CORES["local"][0], edgecolor=CORES["local"][1], label="Roda local (Docker)"),
        Patch(facecolor=CORES["nuvem"][0], edgecolor=CORES["nuvem"][1], label="Roda na nuvem (AWS)"),
        Patch(facecolor=CORES["consumo"][0], edgecolor=CORES["consumo"][1], label="Consumo"),
        plt.Line2D([], [], color=COR_SETA, lw=1.3, label="fluxo de dados"),
        plt.Line2D([], [], color=CORES["nuvem"][1], lw=1.3, ls="--", label="provisionamento (IaC)"),
    ]
    ax.legend(handles=legenda, loc="upper left", bbox_to_anchor=(0.0, 0.962), ncol=6,
              fontsize=7, frameon=False, handlelength=1.6, columnspacing=1.2)
    fig.subplots_adjust(left=0.005, right=0.995, top=0.985, bottom=0.01)
    return fig


def main() -> int:
    """Gera o PNG ao lado deste script."""
    fig = desenhar()
    fig.savefig(SAIDA, dpi=150, facecolor="white")
    print(f"[arquitetura] imagem gravada em {SAIDA.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
