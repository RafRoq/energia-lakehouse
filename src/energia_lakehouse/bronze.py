"""Camada bronze: os dados do ONS como chegaram, com tipos padronizados entre arquivos.

O ONS não mantém o mesmo schema em todos os arquivos. Exemplo real: em GERACAO_USINA-2,
`val_geracao` é texto ("0E-8", "166.13500000") de jan a abr/2026 e número a partir de
mai/2026. Juntar os arquivos direto quebra a leitura, então cada arquivo é lido sozinho,
as colunas de medição (`val_*`) viram double e só então os arquivos são unidos.

Dois leitores com o mesmo resultado:
- `ler_arquivos_spark`: leitura nativa do Spark (Databricks);
- `ler_arquivos_arrow`: pyarrow + createDataFrame (PC com Windows, ou plano B no Databricks).
"""

from __future__ import annotations

from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

PREFIXO_MEDICAO = "val_"


def padronizar_tipos(df: DataFrame) -> DataFrame:
    """Converte as colunas de medição para double (texto inválido vira nulo)."""
    for c in df.columns:
        if c.startswith(PREFIXO_MEDICAO):
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS DOUBLE)"))  # SQL: funciona em qualquer runtime 3.2+
    return df


def _metadados(df: DataFrame) -> DataFrame:
    return df.withColumn("_ingerido_em", F.current_timestamp())


def ler_arquivos_spark(spark, arquivos: list[str | Path]) -> DataFrame:
    """Lê os Parquet um a um com o Spark, padroniza os tipos e une por nome de coluna."""
    if not arquivos:
        raise FileNotFoundError("Nenhum arquivo para ler.")
    partes = [
        padronizar_tipos(spark.read.parquet(str(a))).withColumn("_arquivo_origem", F.lit(Path(a).name))
        for a in arquivos
    ]
    return _metadados(reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), partes))


def ler_arquivos_arrow(spark, arquivos: list[str | Path]) -> DataFrame:
    """Mesmo resultado de `ler_arquivos_spark`, lendo com pyarrow.

    - timestamps viram inteiro em nanossegundos, igual à leitura do Spark com
      `nanosAsLong` (a silver converte para TIMESTAMP_NTZ sem depender de fuso);
    - colunas de medição (`val_*`) viram double, mesmo quando o ONS gravou como texto.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not arquivos:
        raise FileNotFoundError("Nenhum arquivo para ler.")
    tabelas = []
    for arq in arquivos:
        t = pq.read_table(arq).replace_schema_metadata(None)
        colunas = []
        for nome, col in zip(t.column_names, t.columns):
            if pa.types.is_timestamp(col.type):
                col = col.cast(pa.timestamp("ns")).cast(pa.int64())
            elif nome.startswith(PREFIXO_MEDICAO) and not pa.types.is_floating(col.type):
                col = _texto_para_double(col)
            colunas.append(col)
        t = pa.table(colunas, names=t.column_names)
        t = t.append_column("_arquivo_origem", pa.array([Path(arq).name] * t.num_rows))
        tabelas.append(t)
    return _metadados(spark.createDataFrame(pa.concat_tables(tabelas, promote_options="permissive")))


def _texto_para_double(col):
    """Texto -> double; vazio ou inválido vira nulo (como o try_cast do Spark)."""
    import pyarrow as pa

    def conv(x):
        try:
            return float(x) if x is not None and str(x).strip() != "" else None
        except ValueError:
            return None

    return pa.array([conv(x) for x in col.to_pylist()], type=pa.float64())


def ler_arquivos(spark, arquivos: list[str | Path]) -> DataFrame:
    """Tenta a leitura nativa do Spark; se o ambiente não suportar, usa o pyarrow."""
    try:
        df = ler_arquivos_spark(spark, arquivos)
        df.limit(1).collect()  # força a leitura agora para cair no plano B se der erro
        return df
    except Exception as e:  # noqa: BLE001 - qualquer falha de leitura aciona o plano B
        print(f"aviso: leitura nativa do Spark falhou ({str(e).splitlines()[0][:150]}); usando pyarrow")
        return ler_arquivos_arrow(spark, arquivos)
