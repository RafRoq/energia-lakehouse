import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture(scope="session")
def spark():
    from energia_lakehouse.local import spark_local

    s = spark_local("testes")
    yield s
    s.stop()
