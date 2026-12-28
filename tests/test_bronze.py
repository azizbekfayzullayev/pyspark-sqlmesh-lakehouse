from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from lakehouse.bronze import run_bronze
from lakehouse.generate_data import GeneratorConfig, generate_dataset


@pytest.mark.spark
def test_bronze_adds_ingestion_metadata(spark, lakehouse_dirs) -> None:
    generate_dataset(
        GeneratorConfig(
            seed=42,
            days=7,
            output_dir=lakehouse_dirs["raw"],
            n_customers=30,
            n_products=8,
        )
    )
    counts = run_bronze(
        spark=spark,
        raw_dir=lakehouse_dirs["raw"],
        bronze_dir=lakehouse_dirs["bronze"],
        batch_date=date(2026, 12, 21),
    )
    assert set(counts) == {"customers", "products", "orders", "order_items", "payments"}
    orders = spark.read.parquet(str(lakehouse_dirs["bronze"] / "orders"))
    assert orders.count() == counts["orders"]
    for column in ("_ingested_at", "_source_file", "_batch_date"):
        assert column in orders.columns
    sample = orders.select("_source_file", "_batch_date").first()
    assert sample["_source_file"] == "orders.jsonl"
    assert str(sample["_batch_date"]) == "2026-12-21"
    assert orders.schema["order_id"].dataType.simpleString() == "string"
