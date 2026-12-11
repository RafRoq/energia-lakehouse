# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: limpeza, padronização e qualidade
# MAGIC
# MAGIC Lê as tabelas bronze, aplica as limpezas de `src/energia_lakehouse/silver.py` e roda as
# MAGIC checagens de `qualidade.py`. Se alguma checagem **crítica** falhar, o notebook para antes de
# MAGIC gravar a silver, para não propagar dado ruim para a gold.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from energia_lakehouse import pipeline, qualidade, spark_config  # noqa: E402

spark_config.aplicar(spark)

dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("schema", "energia")
BASE = f"{dbutils.widgets.get('catalogo')}.{dbutils.widgets.get('schema')}"

# COMMAND ----------

bronzes = {fonte: spark.table(f"{BASE}.bronze_{fonte}") for fonte in pipeline.SILVER}
silvers = pipeline.gerar_silver(bronzes)

resultados = qualidade.validar_silver(
    silvers["silver_balanco_subsistema"], silvers["silver_geracao_usina"], silvers["silver_carga_diaria"]
)
for r in resultados:
    print(r)
if qualidade.falhou(resultados):
    raise RuntimeError("Checagem crítica de qualidade falhou; silver não foi gravada.")

# COMMAND ----------

for nome, df in silvers.items():
    tabela = f"{BASE}.{nome}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela)
    print(f"{tabela}: {spark.table(tabela).count():,} linhas")
