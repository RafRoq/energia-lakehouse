"""Roda o pipeline completo no PC: bronze -> silver (+ qualidade) -> gold.

As tabelas gold são gravadas em data/gold/*.parquet. Os dados precisam estar em
data/raw/ (rode scripts/baixar_dados.py antes).

Uso:
    python scripts/rodar_local.py
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
sys.stdout.reconfigure(encoding="utf-8")

from energia_lakehouse import pipeline, qualidade  # noqa: E402
from energia_lakehouse.local import gravar_parquet, ler_parquet, spark_local  # noqa: E402


def main() -> None:
    inicio = time.time()
    spark = spark_local()

    print("bronze")
    bronzes = {}
    for fonte in pipeline.SILVER:
        bronzes[fonte] = ler_parquet(spark, RAIZ / "data" / "raw" / fonte).cache()
        print(f"  {fonte}: {bronzes[fonte].count():,} linhas".replace(",", "."))

    print("silver + qualidade")
    silvers = {nome: df.cache() for nome, df in pipeline.gerar_silver(bronzes).items()}
    resultados = qualidade.validar_silver(
        silvers["silver_balanco_subsistema"], silvers["silver_geracao_usina"], silvers["silver_carga_diaria"]
    )
    for r in resultados:
        print(f"  {r}")
    if qualidade.falhou(resultados):
        sys.exit("Checagem crítica de qualidade falhou; gold não foi gerada.")

    print("gold")
    for nome, df in pipeline.gerar_gold(silvers).items():
        n = gravar_parquet(df, RAIZ / "data" / "gold" / f"{nome}.parquet")
        print(f"  {nome}: {n:,} linhas".replace(",", "."))

    print(f"pronto em {time.time() - inicio:.0f}s. Resultados em data/gold/")
    spark.stop()


if __name__ == "__main__":
    main()
