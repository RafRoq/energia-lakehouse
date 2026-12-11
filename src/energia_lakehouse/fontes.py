"""Catálogo das fontes de dados abertos do ONS usadas no projeto e download dos arquivos.

Os arquivos ficam num bucket público do ONS (https://dados.ons.org.br). Usamos Parquet,
que é cerca de 15x menor que o CSV equivalente e já vem tipado.
"""

from __future__ import annotations

import urllib.request
from dataclasses import dataclass
from pathlib import Path

BASE_URL = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset"


@dataclass(frozen=True)
class Fonte:
    nome: str
    pasta: str  # pasta do dataset no bucket do ONS
    padrao_anual: str  # nome do arquivo quando o ONS publica um arquivo por ano
    padrao_mensal: str | None = None  # nome do arquivo quando publica um por mês
    mensal_desde: int | None = None  # primeiro ano publicado em arquivos mensais
    descricao: str = ""

    def arquivos(self, anos: list[int]) -> list[str]:
        """Nomes dos arquivos que cobrem os anos pedidos."""
        nomes: list[str] = []
        for ano in anos:
            if self.padrao_mensal and self.mensal_desde and ano >= self.mensal_desde:
                nomes += [self.padrao_mensal.format(ano=ano, mes=m) for m in range(1, 13)]
            else:
                nomes.append(self.padrao_anual.format(ano=ano))
        return nomes

    def url(self, arquivo: str) -> str:
        return f"{BASE_URL}/{self.pasta}/{arquivo}"


FONTES: dict[str, Fonte] = {
    f.nome: f
    for f in [
        Fonte(
            nome="balanco_subsistema",
            pasta="balanco_energia_subsistema_ho",
            padrao_anual="BALANCO_ENERGIA_SUBSISTEMA_{ano}.parquet",
            descricao="Balanço horário por subsistema: geração por fonte, carga e intercâmbio (MWmed).",
        ),
        Fonte(
            nome="geracao_usina",
            pasta="geracao_usina_2_ho",
            padrao_anual="GERACAO_USINA-2_{ano}.parquet",
            padrao_mensal="GERACAO_USINA-2_{ano}_{mes:02d}.parquet",
            mensal_desde=2022,
            descricao="Geração horária por usina (MWmed). ~500 mil linhas por mês.",
        ),
        Fonte(
            nome="carga_diaria",
            pasta="carga_energia_di",
            padrao_anual="CARGA_ENERGIA_{ano}.parquet",
            descricao="Carga de energia diária por subsistema (MWmed).",
        ),
    ]
}


def baixar(fonte: Fonte, anos: list[int], destino: str | Path, sobrescrever: bool = False) -> list[Path]:
    """Baixa os arquivos da fonte para `destino/<nome da fonte>/`. Pula os que já existem.

    Arquivos que o ONS ainda não publicou (ex.: meses futuros) são ignorados com aviso.
    """
    pasta = Path(destino) / fonte.nome
    pasta.mkdir(parents=True, exist_ok=True)
    baixados: list[Path] = []
    for arquivo in fonte.arquivos(anos):
        alvo = pasta / arquivo
        if alvo.exists() and not sobrescrever:
            baixados.append(alvo)
            continue
        req = urllib.request.Request(fonte.url(arquivo), headers={"User-Agent": "energia-lakehouse"})
        try:
            with urllib.request.urlopen(req, timeout=300) as resp:
                dados = resp.read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                print(f"  aviso: {arquivo} não encontrado no ONS (HTTP {e.code}), pulando")
                continue
            raise
        tmp = alvo.with_suffix(".part")
        tmp.write_bytes(dados)
        tmp.replace(alvo)
        print(f"  {arquivo}: {len(dados) // 1024} KB")
        baixados.append(alvo)
    return baixados
