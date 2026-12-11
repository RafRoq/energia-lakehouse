"""Checagens de qualidade de dados, sem dependências além do PySpark.

Cada regra devolve um `Resultado`. Regras críticas param o pipeline; as não críticas
viram aviso no relatório (ex.: % de medições sem valor, que é normal até certo ponto).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class Resultado:
    tabela: str
    regra: str
    ok: bool
    detalhe: str
    critica: bool = True

    def __str__(self) -> str:
        marca = "OK  " if self.ok else ("ERRO" if self.critica else "AVISO")
        return f"[{marca}] {self.tabela}: {self.regra} ({self.detalhe})"


def chave_unica(df: DataFrame, tabela: str, colunas: list[str]) -> Resultado:
    repetidas = df.groupBy(*colunas).count().where("count > 1").count()
    return Resultado(tabela, f"chave única {colunas}", repetidas == 0, f"{repetidas} chaves repetidas")


def nao_nulos(df: DataFrame, tabela: str, colunas: list[str]) -> Resultado:
    linha = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in colunas]).first()
    nulos = {c: linha[c] or 0 for c in colunas}
    ruins = {c: n for c, n in nulos.items() if n}
    return Resultado(tabela, f"sem nulos em {colunas}", not ruins, f"nulos: {ruins or 0}")


def dominio(df: DataFrame, tabela: str, coluna: str, valores: list[str]) -> Resultado:
    fora = [r[0] for r in df.select(coluna).distinct().where(~F.col(coluna).isin(valores)).collect()]
    return Resultado(tabela, f"{coluna} em {valores}", not fora, f"fora do domínio: {fora[:10]}")


def pct_nulos_max(df: DataFrame, tabela: str, coluna: str, maximo_pct: float) -> Resultado:
    linha = df.select(F.count("*").alias("n"), F.sum(F.col(coluna).isNull().cast("int")).alias("nulos")).first()
    pct = 100 * (linha["nulos"] or 0) / linha["n"] if linha["n"] else 0.0
    return Resultado(
        tabela, f"{coluna} com até {maximo_pct}% nulos", pct <= maximo_pct, f"{pct:.2f}% nulos", critica=False
    )


def nao_vazia(df: DataFrame, tabela: str) -> Resultado:
    n = df.limit(1).count()
    return Resultado(tabela, "tabela não vazia", n > 0, "vazia" if n == 0 else "tem linhas")


SUBSISTEMAS = ["N", "NE", "SE", "S"]


def validar_silver(balanco: DataFrame, geracao_usina: DataFrame, carga: DataFrame) -> list[Resultado]:
    return [
        nao_vazia(balanco, "balanco"),
        chave_unica(balanco, "balanco", ["id_subsistema", "instante"]),
        nao_nulos(balanco, "balanco", ["id_subsistema", "instante", "nome_subsistema"]),
        dominio(balanco, "balanco", "id_subsistema", SUBSISTEMAS + ["SIN"]),
        nao_vazia(geracao_usina, "geracao_usina"),
        nao_nulos(geracao_usina, "geracao_usina", ["instante", "id_subsistema", "usina", "fonte"]),
        dominio(geracao_usina, "geracao_usina", "id_subsistema", SUBSISTEMAS),
        dominio(geracao_usina, "geracao_usina", "fonte", ["hidraulica", "termica", "eolica", "solar", "nuclear"]),
        pct_nulos_max(geracao_usina, "geracao_usina", "geracao_mw", 10.0),
        nao_vazia(carga, "carga_diaria"),
        chave_unica(carga, "carga_diaria", ["id_subsistema", "data"]),
        dominio(carga, "carga_diaria", "id_subsistema", SUBSISTEMAS),
    ]


def falhou(resultados: list[Resultado]) -> bool:
    return any(not r.ok and r.critica for r in resultados)
