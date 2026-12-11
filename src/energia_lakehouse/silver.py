"""Camada silver: limpeza e padronização dos dados brutos (bronze) do ONS.

Problemas reais tratados aqui (encontrados ao perfilar os arquivos de 2026):
- códigos de subsistema com espaços sobrando ("N  ", "NE ") e nomes com espaço na frente;
- datas gravadas em nanossegundos (lidas como inteiro, veja spark_config.py);
- campos vazios ou com "-" que significam "sem valor" (id_ons, ceg);
- ~5% das medições horárias de geração sem valor (mantidas como nulo, não como zero).

Todas as funções recebem e devolvem DataFrames e não fazem I/O, para rodar igual no PC
(testes) e no Databricks.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, NumericType, TimestampType

SUBSISTEMAS = {
    "N": "Norte",
    "NE": "Nordeste",
    "SE": "Sudeste/Centro-Oeste",
    "S": "Sul",
    "SIN": "Sistema Interligado Nacional",
}

# nom_tipousina do ONS -> fonte padronizada
FONTES_USINA = {
    "HIDROELÉTRICA": "hidraulica",
    "TÉRMICA": "termica",
    "EOLIELÉTRICA": "eolica",
    "FOTOVOLTAICA": "solar",
    "NUCLEAR": "nuclear",
}


def _texto(c: str) -> Column:
    """Tira espaços e transforma vazio ou "-" em nulo."""
    v = F.trim(F.col(c))
    return F.when((v == "") | (v == "-"), None).otherwise(v)


def _subsistema(c: str = "id_subsistema") -> Column:
    return F.upper(_texto(c))


def _instante(df: DataFrame, c: str = "din_instante") -> Column:
    """Converte din_instante em TIMESTAMP_NTZ (data e hora "de parede", sem fuso).

    Os horários do ONS são horário de Brasília sem fuso. Guardar como TIMESTAMP comum
    (com fuso) faz a hora escorregar quando a sessão ou o Python usam outro fuso, então
    tudo vira TIMESTAMP_NTZ, e a conversão de nanossegundos é aritmética pura, sem fuso.
    """
    tipo = df.schema[c].dataType
    if isinstance(tipo, LongType):  # nanossegundos desde 1970 (Parquet do ONS)
        return F.expr(f"timestampadd(SECOND, `{c}` div 1000000000, TIMESTAMP_NTZ '1970-01-01 00:00:00')")
    if isinstance(tipo, TimestampType):  # caso o runtime leia TIMESTAMP(NANOS) nativamente
        return F.expr(f"timestampadd(MICROSECOND, unix_micros(`{c}`), TIMESTAMP_NTZ '1970-01-01 00:00:00')")
    if isinstance(tipo, NumericType):
        raise TypeError(f"Tipo inesperado para {c}: {tipo}")
    return F.col(c).cast("timestamp_ntz")


def _mapa(mapa: dict[str, str], col: Column) -> Column:
    return F.create_map(*[F.lit(x) for par in mapa.items() for x in par])[col]


def _num(c: str) -> Column:
    return F.col(c).cast("double")


def limpar_balanco(bronze: DataFrame) -> DataFrame:
    """Balanço horário por subsistema. Uma linha por (subsistema, instante); inclui o total SIN."""
    instante = _instante(bronze)
    df = bronze.select(
        _subsistema().alias("id_subsistema"),
        instante.alias("instante"),
        _num("val_gerhidraulica").alias("geracao_hidraulica_mw"),
        _num("val_gertermica").alias("geracao_termica_mw"),
        _num("val_gereolica").alias("geracao_eolica_mw"),
        _num("val_gersolar").alias("geracao_solar_mw"),
        _num("val_carga").alias("carga_mw"),
        _num("val_intercambio").alias("intercambio_mw"),
    )
    return (
        df.withColumn("nome_subsistema", _mapa(SUBSISTEMAS, F.col("id_subsistema")))
        .withColumn("data", F.to_date("instante"))
        .dropDuplicates(["id_subsistema", "instante"])
    )


def limpar_geracao_usina(bronze: DataFrame) -> DataFrame:
    """Geração horária por usina. Mantém nulos de geração (medição ausente != zero)."""
    tipo_usina = F.upper(_texto("nom_tipousina"))
    df = bronze.select(
        _instante(bronze).alias("instante"),
        _subsistema().alias("id_subsistema"),
        F.upper(_texto("id_estado")).alias("uf"),
        _texto("cod_modalidadeoperacao").alias("modalidade"),
        tipo_usina.alias("tipo_usina"),
        _texto("nom_tipocombustivel").alias("combustivel"),
        _texto("nom_usina").alias("usina"),
        _texto("id_ons").alias("id_ons"),
        _texto("ceg").alias("ceg"),
        _num("val_geracao").alias("geracao_mw"),
    )
    return (
        df.withColumn("fonte", F.coalesce(_mapa(FONTES_USINA, F.col("tipo_usina")), F.lit("outra")))
        .withColumn("nome_subsistema", _mapa(SUBSISTEMAS, F.col("id_subsistema")))
        .withColumn("usina_individual", F.col("modalidade").startswith("TIPO"))
        .withColumn("data", F.to_date("instante"))
        .dropDuplicates()
    )


def limpar_carga_diaria(bronze: DataFrame) -> DataFrame:
    df = bronze.select(
        _subsistema().alias("id_subsistema"),
        _instante(bronze).alias("instante"),
        _num("val_cargaenergiamwmed").alias("carga_media_mw"),
    )
    return (
        df.withColumn("data", F.to_date("instante"))
        .drop("instante")
        .withColumn("nome_subsistema", _mapa(SUBSISTEMAS, F.col("id_subsistema")))
        .dropDuplicates(["id_subsistema", "data"])
    )
