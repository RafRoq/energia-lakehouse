"""Configurações do Spark usadas igual no PC e no Databricks.

Os Parquet do ONS gravam `din_instante` como TIMESTAMP(NANOS), que o Spark não lê
nativamente. Com `nanosAsLong` ele lê como inteiro (nanossegundos desde 1970) e a camada
silver converte para TIMESTAMP_NTZ (sem fuso), então o resultado não depende do fuso
da sessão.
"""

CONFIG_SPARK = {
    "spark.sql.legacy.parquet.nanosAsLong": "true",
}


def aplicar(spark) -> None:
    """Aplica as configurações numa sessão já criada (uso nos notebooks do Databricks)."""
    for chave, valor in CONFIG_SPARK.items():
        try:
            spark.conf.set(chave, valor)
        except Exception as e:  # noqa: BLE001 - algumas configs podem ser bloqueadas no serverless
            print(f"aviso: não foi possível definir {chave}: {e}")
