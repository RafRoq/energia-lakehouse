"""Camada gold: tabelas prontas para análise, painel e assistente em linguagem natural.

Unidades: o ONS publica médias horárias em MW (MWmed). Somar as médias de cada hora dá
energia em MWh; dividimos por 1000 para GWh.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

FONTES_RENOVAVEIS = ["hidraulica", "eolica", "solar"]


def _mes(col: str = "instante"):
    return F.trunc(F.to_date(col), "month")


def geracao_mensal_por_fonte(geracao_usina: DataFrame) -> DataFrame:
    """Energia gerada por mês, subsistema e fonte, com a participação de cada fonte no subsistema."""
    agregado = (
        geracao_usina.groupBy(_mes().alias("mes"), "id_subsistema", "nome_subsistema", "fonte")
        .agg(
            (F.sum("geracao_mw") / 1000).alias("energia_gwh"),
            F.count("geracao_mw").alias("medicoes"),
            F.sum(F.col("geracao_mw").isNull().cast("int")).alias("medicoes_sem_valor"),
        )
    )
    total = Window.partitionBy("mes", "id_subsistema")
    return agregado.withColumn(
        "participacao_pct", F.round(100 * F.col("energia_gwh") / F.sum("energia_gwh").over(total), 2)
    ).withColumn("energia_gwh", F.round("energia_gwh", 3))


def pico_carga_diario(balanco: DataFrame) -> DataFrame:
    """Maior carga horária de cada dia por subsistema e a hora em que ela aconteceu."""
    return (
        balanco.where(F.col("carga_mw").isNotNull())
        .groupBy("data", "id_subsistema", "nome_subsistema")
        .agg(
            F.round(F.max("carga_mw"), 1).alias("carga_pico_mw"),
            F.hour(F.max_by("instante", "carga_mw")).alias("hora_pico"),
            F.round(F.avg("carga_mw"), 1).alias("carga_media_mw"),
            F.count("carga_mw").alias("horas_com_dado"),
        )
    )


def matriz_mensal_subsistema(balanco: DataFrame) -> DataFrame:
    """Participação de cada fonte e das renováveis na geração mensal de cada subsistema (e do SIN)."""
    fontes = {
        "hidraulica": "geracao_hidraulica_mw",
        "termica": "geracao_termica_mw",
        "eolica": "geracao_eolica_mw",
        "solar": "geracao_solar_mw",
    }
    energia = [(F.sum(c) / 1000).alias(f"{f}_gwh") for f, c in fontes.items()]
    df = balanco.groupBy(_mes().alias("mes"), "id_subsistema", "nome_subsistema").agg(
        *energia,
        (F.sum("carga_mw") / 1000).alias("carga_gwh"),
        F.count("instante").alias("horas_com_dado"),
    )
    # mês completo = uma linha por hora do mês (o mês corrente aparece parcial)
    horas_no_mes = F.dayofmonth(F.last_day("mes")) * 24
    df = df.withColumn("mes_completo", F.col("horas_com_dado") >= horas_no_mes)
    total = sum(F.coalesce(F.col(f"{f}_gwh"), F.lit(0.0)) for f in fontes)
    renovavel = sum(F.coalesce(F.col(f"{f}_gwh"), F.lit(0.0)) for f in FONTES_RENOVAVEIS)
    df = df.withColumn("geracao_total_gwh", total).withColumn(
        "renovavel_pct", F.round(100 * renovavel / F.col("geracao_total_gwh"), 2)
    )
    for f in fontes:
        df = df.withColumn(f"{f}_pct", F.round(100 * F.col(f"{f}_gwh") / F.col("geracao_total_gwh"), 2))
    for c in [f"{f}_gwh" for f in fontes] + ["carga_gwh", "geracao_total_gwh"]:
        df = df.withColumn(c, F.round(c, 3))
    return df


def top_usinas_mensal(geracao_usina: DataFrame, n: int = 10) -> DataFrame:
    """As n usinas individuais que mais geraram em cada mês (exclui conjuntos e micro/minigeração)."""
    por_usina = (
        geracao_usina.where("usina_individual")
        .groupBy(_mes().alias("mes"), "usina", "fonte", "id_subsistema", "uf")
        .agg(F.round(F.sum("geracao_mw") / 1000, 3).alias("energia_gwh"))
    )
    rank = Window.partitionBy("mes").orderBy(F.desc("energia_gwh"), "usina")
    return por_usina.withColumn("posicao", F.row_number().over(rank)).where(F.col("posicao") <= n)
