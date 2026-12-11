# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingestão dos dados abertos do ONS
# MAGIC
# MAGIC Baixa os Parquet do ONS para um **Volume** do Unity Catalog e grava uma tabela Delta bronze
# MAGIC por fonte, com os tipos padronizados entre arquivos e a origem de cada linha (`_arquivo_origem`).
# MAGIC
# MAGIC Parâmetros (widgets): catálogo, schema, anos e se deve baixar os arquivos.
# MAGIC Se o seu workspace não tiver acesso à internet, deixe `baixar = nao` e envie os arquivos
# MAGIC para o volume pela interface (Catalog > volume `raw` > Upload), um subdiretório por fonte.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from energia_lakehouse import bronze, spark_config  # noqa: E402
from energia_lakehouse.fontes import FONTES, baixar  # noqa: E402

spark_config.aplicar(spark)

# COMMAND ----------

dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("schema", "energia")
dbutils.widgets.text("anos", "2025,2026")
dbutils.widgets.dropdown("baixar", "sim", ["sim", "nao"])

CATALOGO = dbutils.widgets.get("catalogo")
SCHEMA = dbutils.widgets.get("schema")
ANOS = [int(a) for a in dbutils.widgets.get("anos").split(",")]
BAIXAR = dbutils.widgets.get("baixar") == "sim"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{SCHEMA}.raw")
RAW = f"/Volumes/{CATALOGO}/{SCHEMA}/raw"

# COMMAND ----------

for nome, fonte in FONTES.items():
    if BAIXAR:
        print(f"baixando {nome}")
        arquivos = baixar(fonte, ANOS, RAW)
    else:
        pasta = os.path.join(RAW, nome)
        arquivos = sorted(os.path.join(pasta, a) for a in os.listdir(pasta) if a.endswith(".parquet"))
    df = bronze.ler_arquivos(spark, arquivos)
    tabela = f"{CATALOGO}.{SCHEMA}.bronze_{nome}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela)
    spark.sql(f"COMMENT ON TABLE {tabela} IS 'Bronze: {fonte.descricao} Fonte: dados abertos do ONS.'")
    print(f"{tabela}: {spark.table(tabela).count():,} linhas")
