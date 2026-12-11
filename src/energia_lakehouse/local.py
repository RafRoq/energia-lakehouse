"""Rodar o pipeline no PC (fora do Databricks).

No Windows, o Spark não consegue listar pastas nem gravar arquivos sem o `winutils.exe`
do Hadoop, que só existe em fontes não oficiais. Por isso, localmente:
- a leitura dos Parquet do ONS usa `bronze.ler_arquivos_arrow` (pyarrow -> Spark);
- a gravação dos resultados é feita com pyarrow;
- todas as transformações continuam em Spark, iguais às do Databricks.

O JDK portátil fica em `.tools/jdk-*` (veja o README).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]


def configurar_java() -> None:
    if os.environ.get("JAVA_HOME"):
        return
    jdks = sorted((RAIZ / ".tools").glob("jdk-*"))
    if not jdks:
        raise RuntimeError(
            "Java não encontrado. Instale um JDK 17+ ou siga o passo de setup do README "
            "(JDK portátil em .tools/)."
        )
    os.environ["JAVA_HOME"] = str(jdks[-1])


def spark_local(nome: str = "energia-lakehouse"):
    configurar_java()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    from energia_lakehouse.spark_config import CONFIG_SPARK

    builder = (
        SparkSession.builder.master("local[*]")
        .appName(nome)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    )
    for chave, valor in CONFIG_SPARK.items():
        builder = builder.config(chave, valor)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ler_parquet(spark, pasta: str | Path):
    from energia_lakehouse.bronze import ler_arquivos_arrow

    arquivos = sorted(Path(pasta).glob("*.parquet"))
    if not arquivos:
        raise FileNotFoundError(f"Nenhum .parquet em {pasta}. Rode scripts/baixar_dados.py antes.")
    return ler_arquivos_arrow(spark, arquivos)


def gravar_parquet(df, caminho: str | Path) -> int:
    """Grava um DataFrame pequeno (ex.: gold) em um arquivo Parquet com pyarrow."""
    import pyarrow.parquet as pq

    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    tabela = df.toArrow()
    pq.write_table(tabela, caminho)
    return tabela.num_rows
