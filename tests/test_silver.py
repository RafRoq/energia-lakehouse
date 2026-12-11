from datetime import date, datetime, timezone

from energia_lakehouse import silver

NANOS_2026_11_01 = int(datetime(2026, 11, 1, tzinfo=timezone.utc).timestamp()) * 1_000_000_000

COLUNAS_BALANCO = (
    "id_subsistema string, nom_subsistema string, din_instante string, val_gerhidraulica double, "
    "val_gertermica double, val_gereolica double, val_gersolar double, val_carga double, val_intercambio double"
)


def test_balanco_tira_espacos_e_deduplica(spark):
    linhas = [
        ("N  ", " NORTE", "2026-01-01 00:00:00", 1.0, 2.0, 3.0, 0.0, 6.0, -1.0),
        ("N", "NORTE", "2026-01-01 00:00:00", 1.0, 2.0, 3.0, 0.0, 6.0, -1.0),  # mesma chave
        ("SIN", "SISTEMA INTERLIGADO NACIONAL", "2026-01-01 00:00:00", 9.0, 9.0, 9.0, 9.0, 9.0, 0.0),
    ]
    df = silver.limpar_balanco(spark.createDataFrame(linhas, COLUNAS_BALANCO))
    r = {x["id_subsistema"]: x for x in df.collect()}
    assert set(r) == {"N", "SIN"}
    assert r["N"]["nome_subsistema"] == "Norte"
    assert r["N"]["instante"] == datetime(2026, 1, 1, 0, 0)
    assert r["N"]["data"] == date(2026, 1, 1)
    assert r["N"]["intercambio_mw"] == -1.0  # intercâmbio negativo é válido (subsistema importando)


def test_instante_em_nanossegundos_vira_timestamp_sem_deslocar_hora(spark):
    """19h de 01/11 no arquivo do ONS tem que continuar 19h de 01/11, em qualquer fuso de sessão."""
    nanos_19h = NANOS_2026_11_01 + 19 * 3600 * 10**9
    df = spark.createDataFrame(
        [("S  ", nanos_19h, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0)],
        "id_subsistema string, din_instante long, val_gerhidraulica double, val_gertermica double, "
        "val_gereolica double, val_gersolar double, val_carga double, val_intercambio double",
    )
    fuso_original = spark.conf.get("spark.sql.session.timeZone")
    try:
        for fuso in ["UTC", "America/Sao_Paulo"]:
            spark.conf.set("spark.sql.session.timeZone", fuso)
            r = silver.limpar_balanco(df).first()
            assert r["instante"] == datetime(2026, 11, 1, 19, 0), fuso
            assert r["data"] == date(2026, 11, 1), fuso
    finally:
        spark.conf.set("spark.sql.session.timeZone", fuso_original)


COLUNAS_USINA = (
    "din_instante string, id_subsistema string, nom_subsistema string, id_estado string, nom_estado string, "
    "cod_modalidadeoperacao string, nom_tipousina string, nom_tipocombustivel string, nom_usina string, "
    "id_ons string, ceg string, val_geracao double"
)


def test_geracao_usina_padroniza_fonte_e_campos_vazios(spark):
    linhas = [
        ("2026-11-01 00:00:00", "NE", "NORDESTE", "ba", "BAHIA", "TIPO I", "EOLIELÉTRICA", "Eólica", " EOL X ", "", "-", 5.0),
        ("2026-11-01 00:00:00", "N", "NORTE", "AM", "AMAZONAS", "Pequenas Usinas (MMGD)", "FOTOVOLTAICA",
         "Fotovoltaica", "PQU MMAM MMGD", None, "-", None),
    ]
    df = silver.limpar_geracao_usina(spark.createDataFrame(linhas, COLUNAS_USINA))
    r = {x["usina"]: x for x in df.collect()}
    eol = r["EOL X"]
    assert (eol["fonte"], eol["uf"], eol["id_ons"], eol["ceg"], eol["usina_individual"]) == ("eolica", "BA", None, None, True)
    mmgd = r["PQU MMAM MMGD"]
    assert mmgd["fonte"] == "solar"
    assert mmgd["usina_individual"] is False
    assert mmgd["geracao_mw"] is None  # medição ausente continua nula, não vira zero


def test_tipo_de_usina_desconhecido_vira_outra(spark):
    linhas = [("2026-11-01 00:00:00", "S", "SUL", "RS", "RS", "TIPO I", "MARÉ", "x", "U", "a", "b", 1.0)]
    assert silver.limpar_geracao_usina(spark.createDataFrame(linhas, COLUNAS_USINA)).first()["fonte"] == "outra"


def test_instante_ja_como_timestamp_vira_ntz_pelo_epoch(spark):
    """Se um runtime futuro ler TIMESTAMP(NANOS) nativamente, o resultado tem que ser o mesmo."""
    fuso_original = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        df = spark.sql("SELECT 'S' AS id_subsistema, TIMESTAMP '2026-11-01 19:00:00' AS din_instante, 1.0 AS val_cargaenergiamwmed")
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
        assert silver.limpar_carga_diaria(df).first()["data"] == date(2026, 11, 1)
        assert silver._instante(df).__class__.__name__ == "Column"
        r = df.select(silver._instante(df).alias("i")).first()["i"]
        assert r == datetime(2026, 11, 1, 19, 0)
    finally:
        spark.conf.set("spark.sql.session.timeZone", fuso_original)
