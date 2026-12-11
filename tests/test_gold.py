from datetime import date, datetime

import pytest

from energia_lakehouse import gold

ESQ_USINA = (
    "instante timestamp_ntz, id_subsistema string, nome_subsistema string, fonte string, usina string, "
    "uf string, usina_individual boolean, geracao_mw double"
)


def _usina(spark, linhas):
    return spark.createDataFrame(linhas, ESQ_USINA)


def test_geracao_mensal_soma_mwmed_horario_em_gwh_e_calcula_participacao(spark):
    h = lambda d, hr: datetime(2026, 11, d, hr)  # noqa: E731
    linhas = [
        (h(1, 0), "NE", "Nordeste", "eolica", "A", "BA", True, 600.0),
        (h(1, 1), "NE", "Nordeste", "eolica", "A", "BA", True, 600.0),
        (h(1, 0), "NE", "Nordeste", "solar", "B", "BA", True, 300.0),
        (h(1, 1), "NE", "Nordeste", "solar", "B", "BA", True, None),
    ]
    r = {x["fonte"]: x for x in gold.geracao_mensal_por_fonte(_usina(spark, linhas)).collect()}
    assert r["eolica"]["mes"] == date(2026, 11, 1)
    assert r["eolica"]["energia_gwh"] == pytest.approx(1.2)  # 2 h x 600 MW = 1200 MWh
    assert r["eolica"]["participacao_pct"] == pytest.approx(80.0)
    assert r["solar"]["medicoes_sem_valor"] == 1


def test_top_usinas_ignora_conjuntos_e_respeita_n(spark):
    t = datetime(2026, 11, 1)
    linhas = [
        (t, "SE", "x", "hidraulica", "GRANDE", "PR", True, 900.0),
        (t, "SE", "x", "solar", "CONJUNTO", "SP", False, 5000.0),
        (t, "N", "x", "hidraulica", "MEDIA", "PA", True, 500.0),
        (t, "S", "x", "eolica", "PEQUENA", "RS", True, 100.0),
    ]
    r = gold.top_usinas_mensal(_usina(spark, linhas), n=2).orderBy("posicao").collect()
    assert [x["usina"] for x in r] == ["GRANDE", "MEDIA"]


ESQ_BALANCO = (
    "id_subsistema string, nome_subsistema string, instante timestamp_ntz, data date, geracao_hidraulica_mw double, "
    "geracao_termica_mw double, geracao_eolica_mw double, geracao_solar_mw double, carga_mw double"
)


def test_pico_de_carga_e_hora_do_pico(spark):
    d = date(2026, 11, 10)
    linhas = [("SE", "Sudeste", datetime(2026, 11, 10, h), d, 0.0, 0.0, 0.0, 0.0, c) for h, c in [(10, 40.0), (19, 52.0), (23, 45.0)]]
    r = gold.pico_carga_diario(spark.createDataFrame(linhas, ESQ_BALANCO)).first()
    assert (r["carga_pico_mw"], r["hora_pico"], r["horas_com_dado"]) == (52.0, 19, 3)
    assert r["carga_media_mw"] == pytest.approx(45.7)


def test_matriz_mensal_percentual_renovavel(spark):
    t = datetime(2026, 11, 1, 0)
    linhas = [("NE", "Nordeste", t, t.date(), 100.0, 100.0, 600.0, 200.0, 800.0)]
    r = gold.matriz_mensal_subsistema(spark.createDataFrame(linhas, ESQ_BALANCO)).first()
    assert r["geracao_total_gwh"] == pytest.approx(1.0)
    assert r["renovavel_pct"] == pytest.approx(90.0)  # só a térmica (10%) não é renovável
    assert r["eolica_pct"] == pytest.approx(60.0)
