from __future__ import annotations

import os
from pathlib import Path

import pytest

from lakehouse.spark import get_spark, stop_spark


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    session = get_spark("lakehouse-tests")
    yield session
    stop_spark(session)


@pytest.fixture
def lakehouse_dirs(tmp_path: Path) -> dict[str, Path]:
    dirs = {
        "raw": tmp_path / "raw",
        "bronze": tmp_path / "bronze",
        "silver": tmp_path / "silver",
        "quarantine": tmp_path / "quarantine",
        "quality": tmp_path / "quality",
    }
    for path in dirs.values():
        path.mkdir(parents=True, exist_ok=True)
    return dirs
