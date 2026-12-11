"""Baixa os Parquet do ONS para data/raw/.

Uso:
    python scripts/baixar_dados.py                 # 2025 e 2026, todas as fontes
    python scripts/baixar_dados.py --anos 2024 2025 2026
    python scripts/baixar_dados.py --fontes balanco_subsistema carga_diaria
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.stdout.reconfigure(encoding="utf-8")

from energia_lakehouse.fontes import FONTES, baixar  # noqa: E402

RAIZ = Path(__file__).resolve().parents[1]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--anos", type=int, nargs="+", default=[2025, 2026])
    p.add_argument("--fontes", nargs="+", choices=sorted(FONTES), default=sorted(FONTES))
    p.add_argument("--destino", default=str(RAIZ / "data" / "raw"))
    a = p.parse_args()
    for nome in a.fontes:
        print(f"{nome} ({', '.join(map(str, a.anos))})")
        arquivos = baixar(FONTES[nome], a.anos, a.destino)
        print(f"  {len(arquivos)} arquivos em {Path(a.destino) / nome}")


if __name__ == "__main__":
    main()
