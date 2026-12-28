"""Silver layer: validate, quarantine, deduplicate, and publish clean Parquet tables."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from lakehouse.config import BRONZE_DIR, QUALITY_DIR, QUARANTINE_DIR, SILVER_DIR, TABLES
from lakehouse.spark import get_spark, stop_spark
from lakehouse.validation import (
    TableQuality,
    build_quality_row,
    deduplicate,
    split_valid_and_quarantine,
    validate_customers,
    validate_order_items,
    validate_orders,
    validate_payments,
    validate_products,
    write_quality_report,
    write_quarantine,
    _reason_counts,
)

PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}

SILVER_COLUMNS = {
    "customers": [
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "country",
        "city",
        "signup_date",
        "updated_at",
        "is_active",
    ],
    "products": [
        "product_id",
        "product_name",
        "category",
        "subcategory",
        "unit_price",
        "currency",
        "updated_at",
    ],
    "orders": [
        "order_id",
        "customer_id",
        "order_ts",
        "order_date",
        "status",
        "currency",
        "channel",
        "updated_at",
    ],
    "order_items": [
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "discount_pct",
        "updated_at",
    ],
    "payments": [
        "payment_id",
        "order_id",
        "payment_method",
        "amount",
        "currency",
        "payment_status",
        "paid_at",
        "updated_at",
    ],
}

BRONZE_META = ("_ingested_at", "_source_file", "_batch_date")


def _read_bronze(spark: SparkSession, bronze_dir: Path, table: str) -> DataFrame:
    return spark.read.parquet(str(Path(bronze_dir) / table))


def _business_columns(df: DataFrame) -> DataFrame:
    drop_cols = [c for c in BRONZE_META if c in df.columns]
    return df.drop(*drop_cols) if drop_cols else df


def _publish(
    table: str,
    bronze_df: DataFrame,
    validated: DataFrame,
    silver_dir: Path,
    quarantine_dir: Path,
) -> tuple[DataFrame, TableQuality]:
    total_rows = bronze_df.count()
    valid, quarantined = split_valid_and_quarantine(validated)
    write_quarantine(quarantined, table, quarantine_dir)
    quarantined_rows = quarantined.count()
    deduped, dropped = deduplicate(valid, PRIMARY_KEYS[table])
    silver_df = deduped.select(*SILVER_COLUMNS[table])
    silver_df.write.mode("overwrite").parquet(str(Path(silver_dir) / table))
    quality = build_quality_row(
        table=table,
        total_rows=total_rows,
        valid_rows=silver_df.count(),
        quarantined_rows=quarantined_rows,
        deduplicated_rows=dropped,
        rejection_reasons=_reason_counts(quarantined),
    )
    return silver_df, quality


def run_silver(
    spark: SparkSession | None = None,
    bronze_dir: Path | None = None,
    silver_dir: Path | None = None,
    quarantine_dir: Path | None = None,
    quality_dir: Path | None = None,
) -> dict:
    owns_spark = spark is None
    spark = spark or get_spark("lakehouse-silver")
    bronze_dir = Path(bronze_dir or BRONZE_DIR)
    silver_dir = Path(silver_dir or SILVER_DIR)
    quarantine_dir = Path(quarantine_dir or QUARANTINE_DIR)
    quality_dir = Path(quality_dir or QUALITY_DIR)
    Path(silver_dir).mkdir(parents=True, exist_ok=True)
    Path(quarantine_dir).mkdir(parents=True, exist_ok=True)

    qualities: list[TableQuality] = []
    try:
        customers_bronze = _read_bronze(spark, bronze_dir, "customers")
        customers, q_customers = _publish(
            "customers",
            customers_bronze,
            validate_customers(_business_columns(customers_bronze)),
            silver_dir,
            quarantine_dir,
        )
        qualities.append(q_customers)

        products_bronze = _read_bronze(spark, bronze_dir, "products")
        products, q_products = _publish(
            "products",
            products_bronze,
            validate_products(_business_columns(products_bronze)),
            silver_dir,
            quarantine_dir,
        )
        qualities.append(q_products)

        orders_bronze = _read_bronze(spark, bronze_dir, "orders")
        orders, q_orders = _publish(
            "orders",
            orders_bronze,
            validate_orders(_business_columns(orders_bronze), customers),
            silver_dir,
            quarantine_dir,
        )
        qualities.append(q_orders)

        items_bronze = _read_bronze(spark, bronze_dir, "order_items")
        items, q_items = _publish(
            "order_items",
            items_bronze,
            validate_order_items(_business_columns(items_bronze), orders, products),
            silver_dir,
            quarantine_dir,
        )
        qualities.append(q_items)

        payments_bronze = _read_bronze(spark, bronze_dir, "payments")
        _, q_payments = _publish(
            "payments",
            payments_bronze,
            validate_payments(_business_columns(payments_bronze), orders),
            silver_dir,
            quarantine_dir,
        )
        qualities.append(q_payments)

        report_path = write_quality_report(qualities, quality_dir)
        return {
            "quality_report": str(report_path),
            "tables": {q.table: q.to_dict() for q in qualities},
        }
    finally:
        if owns_spark:
            stop_spark(spark)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate Bronze tables and publish Silver.")
    parser.add_argument("--bronze-dir", type=Path, default=BRONZE_DIR)
    parser.add_argument("--silver-dir", type=Path, default=SILVER_DIR)
    parser.add_argument("--quarantine-dir", type=Path, default=QUARANTINE_DIR)
    parser.add_argument("--quality-dir", type=Path, default=QUALITY_DIR)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> dict:
    args = parse_args(argv)
    result = run_silver(
        bronze_dir=args.bronze_dir,
        silver_dir=args.silver_dir,
        quarantine_dir=args.quarantine_dir,
        quality_dir=args.quality_dir,
    )
    for table, metrics in result["tables"].items():
        print(
            f"silver.{table}: valid={metrics['valid_rows']} "
            f"quarantined={metrics['quarantined_rows']} "
            f"pass_rate={metrics['pass_rate_pct']}%"
        )
    print(f"quality report: {result['quality_report']}")
    return result


if __name__ == "__main__":
    main()
