from energia_lakehouse.fontes import FONTES


def test_geracao_usina_anual_ate_2021_e_mensal_depois():
    arquivos = FONTES["geracao_usina"].arquivos([2021, 2022])
    assert arquivos[0] == "GERACAO_USINA-2_2021.parquet"
    assert arquivos[1] == "GERACAO_USINA-2_2022_01.parquet"
    assert arquivos[-1] == "GERACAO_USINA-2_2022_12.parquet"
    assert len(arquivos) == 13


def test_fontes_anuais():
    assert FONTES["balanco_subsistema"].arquivos([2026]) == ["BALANCO_ENERGIA_SUBSISTEMA_2026.parquet"]
    assert FONTES["carga_diaria"].url("CARGA_ENERGIA_2026.parquet").endswith(
        "/carga_energia_di/CARGA_ENERGIA_2026.parquet"
    )
