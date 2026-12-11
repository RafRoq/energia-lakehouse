"""Gera docs/img/matriz_sin.png: participação de cada fonte na geração do SIN, mês a mês.

Lê data/gold/gold_matriz_mensal_subsistema.parquet (rode scripts/rodar_local.py antes).
Só entram meses completos.
"""

from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

RAIZ = Path(__file__).resolve().parents[1]
sys.stdout.reconfigure(encoding="utf-8")

# Paleta categórica validada (ordem fixa) e tokens de texto/grade
SERIES = [
    ("hidraulica_pct", "Hidráulica", "#257de0"),
    ("termica_pct", "Térmica", "#f47230"),
    ("eolica_pct", "Eólica", "#00b894"),
    ("solar_pct", "Solar", "#f2a600"),
]
TEXTO, TEXTO_2, GRADE, EIXO = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]


def main() -> None:
    df = pd.read_parquet(RAIZ / "data" / "gold" / "gold_matriz_mensal_subsistema.parquet")
    df = df[(df.id_subsistema == "SIN") & df.mes_completo].sort_values("mes")
    x = pd.to_datetime(df.mes)

    fig, ax = plt.subplots(figsize=(10, 5.2), dpi=150)
    fig.patch.set_facecolor("#ffffff")
    finais = {}
    for coluna, nome, cor in SERIES:
        y = df[coluna].to_numpy()
        ax.plot(x, y, color=cor, linewidth=2, solid_capstyle="round")
        ax.scatter(x.iloc[[-1]], y[[-1]], s=36, color=cor, edgecolors="#ffffff", linewidths=2, zorder=3)
        finais[nome] = y[-1]

    # rótulos no fim de cada linha, afastados verticalmente para não se sobreporem
    ordem = sorted(finais.items(), key=lambda kv: kv[1])
    posicoes, minimo = [], 3.2  # distância mínima entre rótulos, em pontos percentuais
    for _, v in ordem:
        posicoes.append(max(v, posicoes[-1] + minimo) if posicoes else v)
    for (nome, v), pos in zip(ordem, posicoes):
        ax.text(x.iloc[-1].to_pydatetime() + timedelta(days=12), float(pos), f"{nome} {v:.0f}%", va="center", fontsize=10, color=TEXTO)

    ax.set_ylim(0, max(df.hidraulica_pct.max() * 1.1, 70))
    ax.set_ylabel("% da geração do SIN", color=TEXTO_2, fontsize=10)
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:.0f}%")
    ax.set_xticks(x[::2])
    ax.set_xticklabels([f"{MESES[d.month - 1]}/{str(d.year)[2:]}" for d in x[::2]], fontsize=9, color=TEXTO_2)
    ax.tick_params(axis="y", labelsize=9, colors=TEXTO_2, length=0)
    ax.tick_params(axis="x", length=0)
    ax.grid(axis="y", color=GRADE, linewidth=0.8)
    ax.set_axisbelow(True)
    for lado in ["top", "right", "left"]:
        ax.spines[lado].set_visible(False)
    ax.spines["bottom"].set_color(EIXO)

    inicio, fim = x.iloc[0], x.iloc[-1]
    titulo = "Matriz elétrica do Sistema Interligado Nacional, mês a mês"
    sub = (
        f"Participação de cada fonte na geração ({MESES[inicio.month - 1]}/{inicio.year} a "
        f"{MESES[fim.month - 1]}/{fim.year}). Renováveis no último mês: {df.renovavel_pct.iloc[-1]:.0f}%."
    )
    fig.text(0.06, 0.95, titulo, fontsize=13, color=TEXTO, weight="bold")
    fig.text(0.06, 0.905, sub, fontsize=10, color=TEXTO_2)
    fig.text(0.06, 0.02, "Fonte: ONS, dados abertos (balanço de energia nos subsistemas). Pipeline: energia-lakehouse.",
             fontsize=8, color=TEXTO_2)
    fig.subplots_adjust(left=0.08, right=0.84, top=0.84, bottom=0.11)

    saida = RAIZ / "docs" / "img" / "matriz_sin.png"
    saida.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(saida, facecolor=fig.get_facecolor())
    print(f"gráfico salvo em {saida}")


if __name__ == "__main__":
    main()
