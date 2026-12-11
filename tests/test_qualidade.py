from energia_lakehouse import qualidade


def test_detecta_chave_repetida_e_dominio_invalido(spark):
    df = spark.createDataFrame([("N", 1), ("N", 1), ("X", 2)], "id_subsistema string, hora int")
    repetida = qualidade.chave_unica(df, "t", ["id_subsistema", "hora"])
    fora = qualidade.dominio(df, "t", "id_subsistema", ["N", "NE", "SE", "S"])
    assert not repetida.ok and "1 chaves repetidas" in repetida.detalhe
    assert not fora.ok and "X" in fora.detalhe
    assert qualidade.falhou([repetida])


def test_percentual_de_nulos_e_so_aviso(spark):
    df = spark.createDataFrame([(1.0,), (None,)], "geracao_mw double")
    r = qualidade.pct_nulos_max(df, "t", "geracao_mw", 10.0)
    assert not r.ok and not r.critica
    assert not qualidade.falhou([r])
