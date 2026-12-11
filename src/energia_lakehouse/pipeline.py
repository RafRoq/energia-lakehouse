"""Montagem das camadas, compartilhada entre o script local e os notebooks do Databricks.

Só define *o que* cada tabela é; onde ler e gravar fica com quem chama.
"""

from __future__ import annotations

from pyspark.sql import DataFrame

from energia_lakehouse import gold, silver

# fonte (bronze) -> (tabela silver, função de limpeza)
SILVER = {
    "balanco_subsistema": ("silver_balanco_subsistema", silver.limpar_balanco),
    "geracao_usina": ("silver_geracao_usina", silver.limpar_geracao_usina),
    "carga_diaria": ("silver_carga_diaria", silver.limpar_carga_diaria),
}

DESCRICAO_GOLD = {
    "gold_geracao_mensal_fonte": (
        "Energia gerada por mês, subsistema e fonte (GWh), a partir da geração por usina do ONS, "
        "com a participação percentual de cada fonte no subsistema."
    ),
    "gold_matriz_mensal_subsistema": (
        "Matriz elétrica mensal por subsistema e do SIN (total nacional): geração por fonte e carga em GWh, "
        "participação de cada fonte e das renováveis (hidráulica + eólica + solar) em %."
    ),
    "gold_pico_carga_diario": (
        "Maior carga horária de cada dia por subsistema e do SIN (MW), hora do pico (0-23, horário de Brasília) "
        "e carga média do dia."
    ),
    "gold_top_usinas_mensal": (
        "Ranking mensal das 10 usinas individuais que mais geraram energia (GWh). "
        "Não inclui conjuntos de usinas nem micro e minigeração distribuída."
    ),
}


def gerar_silver(bronzes: dict[str, DataFrame]) -> dict[str, DataFrame]:
    return {tabela: limpar(bronzes[fonte]) for fonte, (tabela, limpar) in SILVER.items()}


def gerar_gold(silvers: dict[str, DataFrame]) -> dict[str, DataFrame]:
    usina = silvers["silver_geracao_usina"]
    balanco = silvers["silver_balanco_subsistema"]
    return {
        "gold_geracao_mensal_fonte": gold.geracao_mensal_por_fonte(usina),
        "gold_matriz_mensal_subsistema": gold.matriz_mensal_subsistema(balanco),
        "gold_pico_carga_diario": gold.pico_carga_diario(balanco),
        "gold_top_usinas_mensal": gold.top_usinas_mensal(usina, n=10),
    }
