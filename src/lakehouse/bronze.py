"""Bronze ingestion: raw CSV/JSONL to typed Parquet with lineage metadata."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import BRONZE_DIR, DEFAULT_BATCH_DATE, RAW_DIR, TABLES
from lakehouse.schemas import RAW_SCHEMAS
from lakehouse.spark import get_spark, stop_spark

RAW_FORMATS = {
    "customers": "csv",
    "products": "csv",
    "orders": "json",
    "order_items": "csv",
    "payments": "json",
}

RAW_FILES = {
    "customers": "customers.csv",
    "products": "products.csv",
    "orders": "orders.jsonl",
    "order_items": "order_items.csv",
    "payments": "payments.jsonl",
}


def read_raw_table(spark: SparkSession, table: str, raw_dir: Path) -> DataFrame:
    path = str(Path(raw_dir) / RAW_FILES[table])
    schema = RAW_SCHEMAS[table]
    fmt = RAW_FORMATS[table]
    reader = spark.read.schema(schema)
    if fmt == "csv":
        return reader.option("header", True).option("mode", "PERMISSIVE").csv(path)
    return reader.option("mode", "PERMISSIVE").json(path)


def ingest_table(
    spark: SparkSession,
    table: str,
    raw_dir: Path,
    bronze_dir: Path,
    batch_date: date,
    ingested_at: datetime | None = None,
) -> int:
    ingested_at = ingested_at or datetime.now(timezone.utc).replace(tzinfo=None)
    source_file = RAW_FILES[table]
    df = (
        read_raw_table(spark, table, raw_dir)
        .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_batch_date", F.lit(batch_date.isoformat()).cast("date"))
    )
    target = Path(bronze_dir) / table
    df.write.mode("overwrite").parquet(str(target))
    return df.count()


def run_bronze(
    spark: SparkSession | None = None,
    raw_dir: Path | None = None,
    bronze_dir: Path | None = None,
    batch_date: str | date = DEFAULT_BATCH_DATE,
) -> dict[str, int]:
    owns_spark = spark is None
    spark = spark or get_spark("lakehouse-bronze")
    raw_dir = Path(raw_dir or RAW_DIR)
    bronze_dir = Path(bronze_dir or BRONZE_DIR)
    if isinstance(batch_date, str):
        batch_date = date.fromisoformat(batch_date)
    ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
    counts: dict[str, int] = {}
    try:
        for table in TABLES:
            counts[table] = ingest_table(
                spark, table, raw_dir, bronze_dir, batch_date, ingested_at=ingested_at
            )
        return counts
    finally:
        if owns_spark:
            stop_spark(spark)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest raw files into Bronze Parquet.")
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--bronze-dir", type=Path, default=BRONZE_DIR)
    parser.add_argument("--batch-date", default=DEFAULT_BATCH_DATE)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> dict[str, int]:
    args = parse_args(argv)
    counts = run_bronze(raw_dir=args.raw_dir, bronze_dir=args.bronze_dir, batch_date=args.batch_date)
    for table, count in counts.items():
        print(f"bronze.{table}: {count} rows")
    return counts


if __name__ == "__main__":
    main()
