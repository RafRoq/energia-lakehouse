from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

from energia_lakehouse import bronze


def test_padronizar_tipos_converte_texto_em_double(spark):
    df = spark.createDataFrame([("0E-8",), ("166.13500000",), ("",), ("abc",), (None,)], "val_geracao string")
    valores = [r[0] for r in bronze.padronizar_tipos(df).collect()]
    assert valores == [0.0, 166.135, None, None, None]


def test_arrow_une_arquivos_com_schema_diferente(spark, tmp_path):
    """Reproduz o caso real do ONS: val_geracao texto num mês e número no outro."""
    t = pa.timestamp("ns")
    pq.write_table(
        pa.table({"din_instante": pa.array([datetime(2026, 4, 1)], t), "val_geracao": ["12.5"]}),
        tmp_path / "abr.parquet",
    )
    pq.write_table(
        pa.table({"din_instante": pa.array([datetime(2026, 5, 1)], t), "val_geracao": [7.0]}),
        tmp_path / "mai.parquet",
    )
    df = bronze.ler_arquivos_arrow(spark, sorted(tmp_path.glob("*.parquet")))
    linhas = sorted(df.select("din_instante", "val_geracao", "_arquivo_origem").collect())
    tipos = dict(df.dtypes)
    assert (tipos["val_geracao"], tipos["din_instante"]) == ("double", "bigint")  # igual ao nanosAsLong
    nanos = lambda d: int((d - datetime(1970, 1, 1)).total_seconds()) * 10**9  # noqa: E731
    assert [(r[0], r[1], r[2]) for r in linhas] == [
        (nanos(datetime(2026, 4, 1)), 12.5, "abr.parquet"),
        (nanos(datetime(2026, 5, 1)), 7.0, "mai.parquet"),
    ]
    assert "_ingerido_em" in df.columns
