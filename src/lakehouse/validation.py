"""Rule-based PySpark validation, quarantine routing, and quality reporting."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.config import (
    EMAIL_REGEX,
    QUALITY_DIR,
    QUARANTINE_DIR,
    VALID_CATEGORIES,
    VALID_CHANNELS,
    VALID_CURRENCIES,
    VALID_ORDER_STATUSES,
    VALID_PAYMENT_METHODS,
    VALID_PAYMENT_STATUSES,
)


@dataclass
class TableQuality:
    table: str
    total_rows: int
    valid_rows: int
    quarantined_rows: int
    deduplicated_rows: int
    pass_rate_pct: float
    rejection_reasons: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "table": self.table,
            "total_rows": self.total_rows,
            "valid_rows": self.valid_rows,
            "quarantined_rows": self.quarantined_rows,
            "deduplicated_rows": self.deduplicated_rows,
            "pass_rate_pct": self.pass_rate_pct,
            "rejection_reasons": self.rejection_reasons,
        }


def _blank(column: str):
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def _reason(condition, message: str):
    return F.when(condition, F.lit(message))


def attach_rejection_reason(df: DataFrame, rules: Iterable) -> DataFrame:
    reasons = F.concat_ws("; ", *rules)
    return df.withColumn(
        "rejection_reason",
        F.when(F.length(reasons) > 0, reasons).otherwise(F.lit(None).cast("string")),
    )


def split_valid_and_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    quarantined = df.filter(F.col("rejection_reason").isNotNull())
    valid = df.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    return valid, quarantined


def deduplicate(df: DataFrame, key: str, order_col: str = "updated_at") -> tuple[DataFrame, int]:
    window = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last())
    ranked = df.withColumn("_rn", F.row_number().over(window))
    kept = ranked.filter(F.col("_rn") == 1).drop("_rn")
    dropped = ranked.filter(F.col("_rn") > 1).count()
    return kept, dropped


def validate_customers(df: DataFrame) -> DataFrame:
    typed = (
        df.withColumn("signup_date", F.to_date("signup_date"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn(
            "is_active",
            F.when(F.lower(F.col("is_active")).isin("true", "1", "yes"), F.lit(True))
            .when(F.lower(F.col("is_active")).isin("false", "0", "no"), F.lit(False))
            .otherwise(F.lit(None).cast("boolean")),
        )
    )
    rules = [
        _reason(_blank("customer_id"), "null_primary_key"),
        _reason(_blank("email") | ~F.col("email").rlike(EMAIL_REGEX), "malformed_email"),
        _reason(_blank("first_name") | _blank("last_name"), "missing_customer_name"),
        _reason(F.col("signup_date").isNull(), "invalid_signup_date"),
    ]
    return attach_rejection_reason(typed, rules)


def validate_products(df: DataFrame) -> DataFrame:
    typed = (
        df.withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
    )
    rules = [
        _reason(_blank("product_id"), "null_primary_key"),
        _reason(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "non_positive_unit_price"),
        _reason(~F.col("currency").isin(*VALID_CURRENCIES), "invalid_currency"),
        _reason(~F.col("category").isin(*VALID_CATEGORIES), "invalid_category"),
    ]
    return attach_rejection_reason(typed, rules)


def validate_orders(df: DataFrame, valid_customers: DataFrame) -> DataFrame:
    typed = (
        df.withColumn("order_ts", F.to_timestamp("order_ts"))
        .withColumn("order_date", F.to_date("order_date"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("channel", F.lower(F.trim(F.col("channel"))))
    )
    customer_keys = valid_customers.select(F.col("customer_id").alias("_valid_customer_id")).distinct()
    joined = typed.join(
        customer_keys, typed.customer_id == customer_keys._valid_customer_id, "left"
    )
    rules = [
        _reason(_blank("order_id"), "null_primary_key"),
        _reason(_blank("customer_id"), "null_customer_id"),
        _reason(F.col("_valid_customer_id").isNull() & ~_blank("customer_id"), "orphan_customer_id"),
        _reason(~F.col("status").isin(*VALID_ORDER_STATUSES), "invalid_status"),
        _reason(~F.col("currency").isin(*VALID_CURRENCIES), "invalid_currency"),
        _reason(~F.col("channel").isin(*VALID_CHANNELS), "invalid_channel"),
        _reason(F.col("order_date").isNull() | F.col("order_ts").isNull(), "invalid_order_timestamp"),
    ]
    flagged = attach_rejection_reason(joined, rules)
    return flagged.drop("_valid_customer_id")


def validate_order_items(
    df: DataFrame, valid_orders: DataFrame, valid_products: DataFrame
) -> DataFrame:
    typed = (
        df.withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("discount_pct", F.col("discount_pct").cast("double"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )
    order_keys = valid_orders.select(F.col("order_id").alias("_valid_order_id")).distinct()
    product_keys = valid_products.select(F.col("product_id").alias("_valid_product_id")).distinct()
    joined = typed.join(order_keys, typed.order_id == order_keys._valid_order_id, "left").join(
        product_keys, typed.product_id == product_keys._valid_product_id, "left"
    )
    rules = [
        _reason(_blank("order_item_id"), "null_primary_key"),
        _reason(_blank("order_id") | F.col("_valid_order_id").isNull(), "orphan_order_id"),
        _reason(_blank("product_id") | F.col("_valid_product_id").isNull(), "orphan_product_id"),
        _reason(F.col("quantity").isNull() | (F.col("quantity") <= 0), "non_positive_quantity"),
        _reason(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "non_positive_unit_price"),
        _reason(
            F.col("discount_pct").isNull()
            | (F.col("discount_pct") < 0)
            | (F.col("discount_pct") > 1),
            "invalid_discount_pct",
        ),
    ]
    flagged = attach_rejection_reason(joined, rules)
    return flagged.drop("_valid_order_id", "_valid_product_id")


def validate_payments(df: DataFrame, valid_orders: DataFrame) -> DataFrame:
    typed = (
        df.withColumn("amount", F.col("amount").cast("double"))
        .withColumn("paid_at", F.to_timestamp("paid_at"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("payment_status", F.lower(F.trim(F.col("payment_status"))))
        .withColumn("payment_method", F.lower(F.trim(F.col("payment_method"))))
    )
    order_keys = valid_orders.select(F.col("order_id").alias("_valid_order_id")).distinct()
    joined = typed.join(order_keys, typed.order_id == order_keys._valid_order_id, "left")
    rules = [
        _reason(_blank("payment_id"), "null_primary_key"),
        _reason(_blank("order_id") | F.col("_valid_order_id").isNull(), "orphan_order_id"),
        _reason(F.col("amount").isNull() | (F.col("amount") <= 0), "non_positive_amount"),
        _reason(~F.col("currency").isin(*VALID_CURRENCIES), "invalid_currency"),
        _reason(~F.col("payment_status").isin(*VALID_PAYMENT_STATUSES), "invalid_payment_status"),
        _reason(~F.col("payment_method").isin(*VALID_PAYMENT_METHODS), "invalid_payment_method"),
    ]
    flagged = attach_rejection_reason(joined, rules)
    return flagged.drop("_valid_order_id")


def _reason_counts(quarantined: DataFrame) -> dict[str, int]:
    if quarantined.rdd.isEmpty():
        return {}
    exploded = quarantined.select(F.explode(F.split("rejection_reason", "; ")).alias("reason"))
    rows = exploded.groupBy("reason").count().collect()
    return {row["reason"]: int(row["count"]) for row in rows}


def write_quarantine(df: DataFrame, table: str, quarantine_dir: Path) -> None:
    target = Path(quarantine_dir) / table
    df.write.mode("overwrite").parquet(str(target))


def build_quality_row(
    table: str,
    total_rows: int,
    valid_rows: int,
    quarantined_rows: int,
    deduplicated_rows: int,
    rejection_reasons: dict[str, int],
) -> TableQuality:
    pass_rate = round((valid_rows / total_rows) * 100.0, 2) if total_rows else 0.0
    return TableQuality(
        table=table,
        total_rows=total_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        deduplicated_rows=deduplicated_rows,
        pass_rate_pct=pass_rate,
        rejection_reasons=rejection_reasons,
    )


def write_quality_report(tables: list[TableQuality], quality_dir: Path | None = None) -> Path:
    quality_dir = Path(quality_dir or QUALITY_DIR)
    quality_dir.mkdir(parents=True, exist_ok=True)
    total_rows = sum(t.total_rows for t in tables)
    valid_rows = sum(t.valid_rows for t in tables)
    quarantined_rows = sum(t.quarantined_rows for t in tables)
    report = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "overall": {
            "total_rows": total_rows,
            "valid_rows": valid_rows,
            "quarantined_rows": quarantined_rows,
            "pass_rate_pct": round((valid_rows / total_rows) * 100.0, 2) if total_rows else 0.0,
        },
        "tables": {t.table: t.to_dict() for t in tables},
    }
    path = quality_dir / "quality_report.json"
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return path


def default_quarantine_dir() -> Path:
    return QUARANTINE_DIR
