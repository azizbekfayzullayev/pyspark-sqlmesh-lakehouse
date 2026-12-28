from __future__ import annotations

import json
from pathlib import Path

import pytest

from lakehouse.pipeline import run_pipeline


@pytest.mark.spark
def test_pipeline_generate_bronze_silver_quality(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    quarantine = tmp_path / "quarantine"
    quality = tmp_path / "quality"
    result = run_pipeline(
        seed=42,
        days=7,
        raw_dir=raw,
        bronze_dir=bronze,
        silver_dir=silver,
        quarantine_dir=quarantine,
        quality_dir=quality,
    )
    report = result["quality_report"]
    assert report["overall"]["total_rows"] > 0
    assert report["overall"]["valid_rows"] > 0
    assert (quality / "quality_report.json").exists()
    for table in ("customers", "products", "orders", "order_items", "payments"):
        assert (silver / table).exists()
        assert (bronze / table).exists()
        assert (quarantine / table).exists()
    loaded = json.loads((quality / "quality_report.json").read_text(encoding="utf-8"))
    assert loaded["tables"]["orders"]["deduplicated_rows"] >= 0
