"""Explicit Spark schemas for raw, bronze, and silver tables."""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CUSTOMERS_RAW_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("signup_date", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("is_active", StringType(), True),
    ]
)

PRODUCTS_RAW_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("subcategory", StringType(), True),
        StructField("unit_price", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)

ORDERS_RAW_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_ts", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("status", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)

ORDER_ITEMS_RAW_SCHEMA = StructType(
    [
        StructField("order_item_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("unit_price", StringType(), True),
        StructField("discount_pct", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)

PAYMENTS_RAW_SCHEMA = StructType(
    [
        StructField("payment_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("paid_at", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)

RAW_SCHEMAS = {
    "customers": CUSTOMERS_RAW_SCHEMA,
    "products": PRODUCTS_RAW_SCHEMA,
    "orders": ORDERS_RAW_SCHEMA,
    "order_items": ORDER_ITEMS_RAW_SCHEMA,
    "payments": PAYMENTS_RAW_SCHEMA,
}

INGESTION_FIELDS = [
    StructField("_ingested_at", TimestampType(), False),
    StructField("_source_file", StringType(), False),
    StructField("_batch_date", DateType(), False),
]


def bronze_schema(table: str) -> StructType:
    return StructType(list(RAW_SCHEMAS[table].fields) + INGESTION_FIELDS)


CUSTOMERS_SILVER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("signup_date", DateType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("is_active", BooleanType(), True),
    ]
)

PRODUCTS_SILVER_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("subcategory", StringType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

ORDERS_SILVER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("order_ts", TimestampType(), True),
        StructField("order_date", DateType(), True),
        StructField("status", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

ORDER_ITEMS_SILVER_SCHEMA = StructType(
    [
        StructField("order_item_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount_pct", DoubleType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

PAYMENTS_SILVER_SCHEMA = StructType(
    [
        StructField("payment_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("payment_method", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("paid_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)
