"""Gera dashboards/matriz_eletrica.lvdash.json, o painel AI/BI do Databricks.

O painel fica versionado no repositório como arquivo (.lvdash.json): no Databricks, ele abre
direto pela Git folder ou pode ser importado em Workspace > Import.

Uso:
    python scripts/gerar_painel.py
"""

from __future__ import annotations

import json
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
BASE = "workspace.energia"

# Paleta categórica validada (ordem fixa por fonte). São os tons do modo escuro, que passam
# no validador tanto no tema escuro quanto no claro do painel.
CORES = {"Hidráulica": "#338ced", "Térmica": "#e76624", "Eólica": "#00a888", "Solar": "#d28e05", "Nuclear": "#e24d8b"}
ESCALA_FONTE = {
    "type": "categorical",
    "mappings": [{"value": nome, "color": cor} for nome, cor in CORES.items()],
}
NOME_FONTE_SQL = (
    "CASE fonte WHEN 'hidraulica' THEN 'Hidráulica' WHEN 'termica' THEN 'Térmica' "
    "WHEN 'eolica' THEN 'Eólica' WHEN 'solar' THEN 'Solar' WHEN 'nuclear' THEN 'Nuclear' ELSE 'Outra' END"
)
ULTIMO_MES = f"(SELECT max(mes) FROM {BASE}.gold_matriz_mensal_subsistema WHERE id_subsistema = 'SIN' AND mes_completo)"
STACK = "stack(4, 'Hidráulica', {h}, 'Térmica', {t}, 'Eólica', {e}, 'Solar', {s})"

DATASETS = {
    "kpis": (
        "Indicadores do último mês",
        f"""SELECT mes, renovavel_pct, round(geracao_total_gwh / 1000, 1) AS geracao_twh, round(carga_gwh / 1000, 1) AS carga_twh
FROM {BASE}.gold_matriz_mensal_subsistema
WHERE id_subsistema = 'SIN' AND mes = {ULTIMO_MES}""",
    ),
    "participacao": (
        "Participação por fonte no SIN",
        f"""SELECT mes, fonte, pct FROM (
  SELECT mes, {STACK.format(h='hidraulica_pct', t='termica_pct', e='eolica_pct', s='solar_pct')} AS (fonte, pct)
  FROM {BASE}.gold_matriz_mensal_subsistema
  WHERE id_subsistema = 'SIN' AND mes_completo
)""",
    ),
    "regioes": (
        "Geração por subsistema e fonte no último mês",
        f"""SELECT nome_subsistema, fonte, round(gwh, 1) AS gwh FROM (
  SELECT nome_subsistema, {STACK.format(h='hidraulica_gwh', t='termica_gwh', e='eolica_gwh', s='solar_gwh')} AS (fonte, gwh)
  FROM {BASE}.gold_matriz_mensal_subsistema
  WHERE id_subsistema <> 'SIN' AND mes = {ULTIMO_MES}
)""",
    ),
    "top_usinas": (
        "Usinas que mais geraram no último mês",
        f"""SELECT usina, {NOME_FONTE_SQL} AS fonte, uf, energia_gwh, posicao
FROM {BASE}.gold_top_usinas_mensal
WHERE mes = {ULTIMO_MES}""",
    ),
    "pico": (
        "Pico diário de carga no SIN",
        f"""SELECT data, carga_pico_mw, hora_pico
FROM {BASE}.gold_pico_carga_diario
WHERE id_subsistema = 'SIN'""",
    ),
}


def _campos(dataset: str, nomes: list[str]) -> list[dict]:
    return [{"name": "main_query", "query": {
        "datasetName": dataset,
        "fields": [{"name": n, "expression": f"`{n}`"} for n in nomes],
        "disaggregated": True,
    }}]


def _frame(titulo: str, descricao: str | None = None) -> dict:
    f = {"showTitle": True, "title": titulo}
    if descricao:
        f.update(showDescription=True, description=descricao)
    return f


def texto(nome: str, linhas: list[str]) -> dict:
    return {"name": nome, "multilineTextboxSpec": {"lines": linhas}}


def contador(nome: str, campo: str, titulo: str, descricao: str) -> dict:
    return {
        "name": nome,
        "queries": _campos("kpis", [campo]),
        "spec": {"version": 2, "widgetType": "counter",
                 "encodings": {"value": {"fieldName": campo, "displayName": titulo}},
                 "frame": _frame(titulo, descricao)},
    }


def grafico(nome, tipo, dataset, x, y, cor=None, titulo="", descricao=None, horizontal=False):
    campos = [x["fieldName"], y["fieldName"]] + ([cor] if cor else [])
    enc = {"x": x, "y": y}
    if cor:
        enc["color"] = {"fieldName": cor, "scale": ESCALA_FONTE, "displayName": "Fonte"}
    return {
        "name": nome,
        "queries": _campos(dataset, campos),
        "spec": {"version": 3, "widgetType": tipo, "encodings": enc, "frame": _frame(titulo, descricao)},
    }


def pos(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def painel() -> dict:
    tempo = lambda campo, nome: {"fieldName": campo, "scale": {"type": "temporal"}, "displayName": nome}  # noqa: E731
    quant = lambda campo, nome: {"fieldName": campo, "scale": {"type": "quantitative"}, "displayName": nome}  # noqa: E731
    cat = lambda campo, nome, **kw: {"fieldName": campo, "scale": {"type": "categorical", **kw}, "displayName": nome}  # noqa: E731

    layout = [
        (texto("titulo", [
            "## Matriz elétrica do Brasil\n",
            "Dados abertos do ONS processados pelo pipeline [energia-lakehouse]"
            "(https://github.com/RafRoq/energia-lakehouse): bronze → silver → gold, com checagens de qualidade.\n",
        ]), pos(0, 0, 6, 2)),
        (contador("kpi_renovavel", "renovavel_pct", "Renováveis (%)",
                  "Participação de hidráulica, eólica e solar na geração do SIN no último mês completo"), pos(0, 2, 2, 3)),
        (contador("kpi_geracao", "geracao_twh", "Geração (TWh)", "Energia gerada no SIN no último mês completo"), pos(2, 2, 2, 3)),
        (contador("kpi_carga", "carga_twh", "Carga (TWh)", "Energia consumida no SIN no último mês completo"), pos(4, 2, 2, 3)),
        (grafico("linha_participacao", "line", "participacao",
                 tempo("mes", "Mês"), quant("pct", "% da geração"), cor="fonte",
                 titulo="Participação de cada fonte na geração do SIN",
                 descricao="Meses completos. A hidráulica cai no período seco e eólica e solar ocupam o espaço."),
         pos(0, 5, 6, 6)),
        (grafico("barras_regioes", "bar", "regioes",
                 quant("gwh", "GWh"), cat("nome_subsistema", "Subsistema"), cor="fonte",
                 titulo="Geração por subsistema e fonte (último mês)"),
         pos(0, 11, 3, 7)),
        (grafico("barras_usinas", "bar", "top_usinas",
                 quant("energia_gwh", "GWh"), cat("usina", "Usina", sort={"by": "x-reversed"}), cor="fonte",
                 titulo="10 usinas que mais geraram (último mês)",
                 descricao="Só usinas individuais; conjuntos e geração distribuída ficam de fora."),
         pos(3, 11, 3, 7)),
        (grafico("linha_pico", "line", "pico",
                 tempo("data", "Dia"), quant("carga_pico_mw", "MW"),
                 titulo="Pico diário de carga no SIN (MW)",
                 descricao="Maior carga horária de cada dia no Sistema Interligado Nacional."),
         pos(0, 18, 6, 5)),
        (texto("rodape", [
            "Fonte: ONS, dados abertos (balanço de energia nos subsistemas, geração por usina e carga diária). "
            "SIN = Sistema Interligado Nacional.",
        ]), pos(0, 23, 6, 1)),
    ]
    return {
        "datasets": [
            {"name": nome, "displayName": titulo, "queryLines": [linha + "\n" for linha in sql.splitlines()]}
            for nome, (titulo, sql) in DATASETS.items()
        ],
        "pages": [{
            "name": "matriz",
            "displayName": "Matriz elétrica",
            "layout": [{"widget": w, "position": p} for w, p in layout],
        }],
    }


def main() -> None:
    saida = RAIZ / "dashboards" / "matriz_eletrica.lvdash.json"
    saida.parent.mkdir(exist_ok=True)
    saida.write_text(json.dumps(painel(), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"painel salvo em {saida}")


if __name__ == "__main__":
    main()
