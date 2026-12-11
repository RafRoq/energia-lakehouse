# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: tabelas para análise, painel e assistente
# MAGIC
# MAGIC Gera as tabelas gold a partir da silver e grava uma descrição em cada uma. As descrições
# MAGIC ajudam quem consulta e também o assistente em linguagem natural (Genie) a entender os dados.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from energia_lakehouse import pipeline, spark_config  # noqa: E402

spark_config.aplicar(spark)

dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("schema", "energia")
BASE = f"{dbutils.widgets.get('catalogo')}.{dbutils.widgets.get('schema')}"

# COMMAND ----------

silvers = {nome: spark.table(f"{BASE}.{nome}") for nome, _ in pipeline.SILVER.values()}

for nome, df in pipeline.gerar_gold(silvers).items():
    tabela = f"{BASE}.{nome}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela)
    descricao = pipeline.DESCRICAO_GOLD[nome].replace("'", "")
    spark.sql(f"COMMENT ON TABLE {tabela} IS '{descricao}'")
    print(f"{tabela}: {spark.table(tabela).count():,} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência rápida: participação das renováveis no SIN por mês

# COMMAND ----------

display(
    spark.table(f"{BASE}.gold_matriz_mensal_subsistema")
    .where("id_subsistema = 'SIN'")
    .select("mes", "renovavel_pct", "hidraulica_pct", "eolica_pct", "solar_pct", "termica_pct")
    .orderBy("mes")
)
