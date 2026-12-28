"""Shared paths, enums, and pipeline defaults."""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.environ.get("LAKEHOUSE_DATA_DIR", PROJECT_ROOT / "data"))

RAW_DIR = DATA_DIR / "raw"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
QUARANTINE_DIR = DATA_DIR / "quarantine"
QUALITY_DIR = DATA_DIR / "quality"
WAREHOUSE_DIR = DATA_DIR / "warehouse"

DEFAULT_SEED = 42
DEFAULT_DAYS = 21
DEFAULT_START_DATE = "2026-12-01"
DEFAULT_BATCH_DATE = "2026-12-21"

TABLES = ("customers", "products", "orders", "order_items", "payments")

VALID_ORDER_STATUSES = (
    "pending",
    "paid",
    "shipped",
    "completed",
    "cancelled",
    "refunded",
)
VALID_PAYMENT_STATUSES = ("authorized", "captured", "failed", "refunded")
VALID_CURRENCIES = ("USD", "EUR", "GBP")
VALID_CHANNELS = ("web", "mobile", "marketplace")
VALID_PAYMENT_METHODS = ("card", "paypal", "bank_transfer", "wallet")
VALID_CATEGORIES = ("electronics", "home", "apparel", "beauty", "sports")

EMAIL_REGEX = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
