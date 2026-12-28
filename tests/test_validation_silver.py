from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from lakehouse.bronze import run_bronze
from lakehouse.generate_data import GeneratorConfig, generate_dataset
from lakehouse.silver import run_silver
from lakehouse.validation import deduplicate, validate_customers, validate_products


def _prepare_bronze(spark, dirs) -> None:
    generate_dataset(
        GeneratorConfig(
            seed=42,
            days=10,
            output_dir=dirs["raw"],
            n_customers=40,
            n_products=10,
        )
    )
    run_bronze(
        spark=spark,
        raw_dir=dirs["raw"],
        bronze_dir=dirs["bronze"],
        batch_date=date(2026, 12, 21),
    )


@pytest.mark.spark
def test_customer_validation_flags_bad_email_and_null_keys(spark, lakehouse_dirs) -> None:
    _prepare_bronze(spark, lakehouse_dirs)
    bronze = spark.read.parquet(str(lakehouse_dirs["bronze"] / "customers")).drop(
        "_ingested_at", "_source_file", "_batch_date"
    )
    validated = validate_customers(bronze)
    reasons = [
        row["rejection_reason"]
        for row in validated.filter(F.col("rejection_reason").isNotNull())
        .select("rejection_reason")
        .collect()
    ]
    joined = " ".join(reasons)
    assert "malformed_email" in joined
    assert "null_primary_key" in joined


@pytest.mark.spark
def test_product_validation_flags_negative_prices(spark, lakehouse_dirs) -> None:
    _prepare_bronze(spark, lakehouse_dirs)
    bronze = spark.read.parquet(str(lakehouse_dirs["bronze"] / "products")).drop(
        "_ingested_at", "_source_file", "_batch_date"
    )
    validated = validate_products(bronze)
    bad = validated.filter(F.col("rejection_reason").contains("non_positive_unit_price"))
    assert bad.count() > 0


@pytest.mark.spark
def test_deduplicate_keeps_latest_updated_at(spark) -> None:
    rows = [
        ("O1", "paid", "2026-12-01T10:00:00"),
        ("O1", "completed", "2026-12-01T16:00:00"),
        ("O2", "paid", "2026-12-01T11:00:00"),
    ]
    df = spark.createDataFrame(rows, ["order_id", "status", "updated_at"]).withColumn(
        "updated_at", F.to_timestamp("updated_at")
    )
    kept, dropped = deduplicate(df, "order_id")
    assert dropped == 1
    result = {row["order_id"]: row["status"] for row in kept.collect()}
    assert result["O1"] == "completed"
    assert result["O2"] == "paid"


@pytest.mark.spark
def test_silver_quarantine_and_quality_report(spark, lakehouse_dirs) -> None:
    _prepare_bronze(spark, lakehouse_dirs)
    result = run_silver(
        spark=spark,
        bronze_dir=lakehouse_dirs["bronze"],
        silver_dir=lakehouse_dirs["silver"],
        quarantine_dir=lakehouse_dirs["quarantine"],
        quality_dir=lakehouse_dirs["quality"],
    )
    report = json.loads(Path(result["quality_report"]).read_text(encoding="utf-8"))
    assert report["overall"]["quarantined_rows"] > 0
    assert 70.0 <= report["overall"]["pass_rate_pct"] <= 99.5

    orders = spark.read.parquet(str(lakehouse_dirs["silver"] / "orders"))
    assert orders.filter(F.col("order_id").isNull() | (F.col("order_id") == "")).count() == 0
    assert orders.groupBy("order_id").count().filter(F.col("count") > 1).count() == 0
    assert orders.filter(~F.col("currency").isin("USD", "EUR", "GBP")).count() == 0

    quarantined_orders = spark.read.parquet(str(lakehouse_dirs["quarantine"] / "orders"))
    assert "rejection_reason" in quarantined_orders.columns
    assert quarantined_orders.count() == report["tables"]["orders"]["quarantined_rows"]

    customers = spark.read.parquet(str(lakehouse_dirs["silver"] / "customers"))
    assert customers.filter(~F.col("email").rlike(r"^[^@]+@[^@]+\.[^@]+$")).count() == 0
