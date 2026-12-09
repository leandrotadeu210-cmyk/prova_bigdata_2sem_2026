"""Gera os gráficos de `docs/visualizacao.md` a partir das saídas do pipeline.

Uso (depois de rodar o pipeline com --artefatos):
    ./run.sh pipeline --input data/amostra --output saida/pipeline_summary.json --artefatos saida
    python scripts/gerar_graficos.py --artefatos saida --dados data/amostra --saida docs/img

Ferramenta de documentação: usa matplotlib, que não faz parte do runtime
(`requirements.txt`).
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

AZUL = "#2a6fdb"
CINZA = "#9aa5b1"


def _ler_csv(caminho: Path) -> list[dict[str, str]]:
    with caminho.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def grafico_receita_categoria(artefatos: Path, destino: Path) -> None:
    """Barras horizontais ordenadas: quanto cada categoria fatura e qual a sua fatia."""
    linhas = sorted(_ler_csv(artefatos / "dashboard_dataset.csv"), key=lambda linha: int(linha["rank"]), reverse=True)
    categorias = [linha["category"] for linha in linhas]
    receitas = [float(linha["revenue"]) for linha in linhas]
    fatias = [linha["pct_share"] for linha in linhas]

    fig, ax = plt.subplots(figsize=(8, 4), dpi=150)
    cores = [CINZA] * (len(linhas) - 1) + [AZUL]
    barras = ax.barh(categorias, receitas, color=cores)
    for barra, receita, fatia in zip(barras, receitas, fatias):
        ax.text(barra.get_width(), barra.get_y() + barra.get_height() / 2,
                f"  R$ {receita:,.2f} ({fatia}%)".replace(",", "X").replace(".", ",").replace("X", "."),
                va="center", fontsize=9)
    ax.set_title("Receita por categoria (eventos purchase)", loc="left", fontsize=12)
    ax.set_xlabel("Receita (R$)")
    ax.set_xlim(0, max(receitas) * 1.35)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(destino)
    plt.close(fig)


def grafico_funil(artefatos: Path, destino: Path) -> None:
    """Funil de eventos: quantos eventos há em cada etapa e a taxa relativa a views."""
    resumo = json.loads((artefatos / "pipeline_summary.json").read_text(encoding="utf-8"))
    etapas = ["view", "add_to_cart", "purchase"]
    valores = [resumo["event_counts"].get(e, 0) for e in etapas]
    base = valores[0] or 1

    fig, ax = plt.subplots(figsize=(8, 3.6), dpi=150)
    barras = ax.bar(["Visualização", "Carrinho", "Compra"], valores, color=[CINZA, CINZA, AZUL])
    for barra, valor in zip(barras, valores):
        ax.text(barra.get_x() + barra.get_width() / 2, barra.get_height(),
                f"{valor}\n({valor / base * 100:.1f}% das views)".replace(".", ","),
                ha="center", va="bottom", fontsize=9)
    ax.set_title("Funil de eventos", loc="left", fontsize=12)
    ax.set_ylabel("Eventos")
    ax.set_ylim(0, max(valores) * 1.3)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(destino)
    plt.close(fig)


def grafico_sentimento_rating(dados: Path, artefatos: Path, destino: Path) -> None:
    """Barras empilhadas: distribuição do sentimento calculado por rating."""
    reviews = pd.read_json(dados / "reviews.jsonl", lines=True)
    sentimento = pd.read_csv(artefatos / "sentiment.csv")
    junto = reviews.merge(sentimento, on="review_id")
    tabela = pd.crosstab(junto["rating"], junto["sentiment"]).reindex(
        columns=["neg", "neu", "pos"], fill_value=0
    ).reindex(range(1, 6), fill_value=0)

    fig, ax = plt.subplots(figsize=(8, 3.6), dpi=150)
    base = [0] * len(tabela)
    for coluna, cor, rotulo in (("neg", "#d64545", "negativo"), ("neu", CINZA, "neutro"), ("pos", AZUL, "positivo")):
        ax.bar(tabela.index.astype(str), tabela[coluna], bottom=base, color=cor, label=rotulo)
        base = [b + v for b, v in zip(base, tabela[coluna])]
    ax.set_title("Sentimento calculado por rating da review", loc="left", fontsize=12)
    ax.set_xlabel("Rating (1 a 5)")
    ax.set_ylabel("Reviews")
    ax.set_ylim(0, max(base) * 1.35 if max(base) else 1)
    ax.legend(frameon=False, ncol=3, loc="upper right")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(destino)
    plt.close(fig)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artefatos", type=Path, default=Path("saida"))
    parser.add_argument("--dados", type=Path, default=Path("data/amostra"))
    parser.add_argument("--saida", type=Path, default=Path("docs/img"))
    args = parser.parse_args()
    args.saida.mkdir(parents=True, exist_ok=True)

    grafico_receita_categoria(args.artefatos, args.saida / "receita_por_categoria.png")
    grafico_funil(args.artefatos, args.saida / "funil_eventos.png")
    grafico_sentimento_rating(args.dados, args.artefatos, args.saida / "sentimento_por_rating.png")
    print(f"gráficos gravados em {args.saida}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
