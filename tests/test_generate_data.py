from __future__ import annotations

import csv
import json
from pathlib import Path

from lakehouse.generate_data import GeneratorConfig, generate_dataset


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _read_jsonl(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def test_generator_is_deterministic(tmp_path: Path) -> None:
    first = tmp_path / "a"
    second = tmp_path / "b"
    cfg_a = GeneratorConfig(seed=42, days=14, output_dir=first, n_customers=40, n_products=10)
    cfg_b = GeneratorConfig(seed=42, days=14, output_dir=second, n_customers=40, n_products=10)
    manifest_a = generate_dataset(cfg_a)
    manifest_b = generate_dataset(cfg_b)
    assert manifest_a["row_counts"] == manifest_b["row_counts"]
    assert (first / "orders.jsonl").read_text(encoding="utf-8") == (
        second / "orders.jsonl"
    ).read_text(encoding="utf-8")
    assert (first / "customers.csv").read_text(encoding="utf-8") == (
        second / "customers.csv"
    ).read_text(encoding="utf-8")


def test_generator_writes_all_tables_and_dirty_records(tmp_path: Path) -> None:
    manifest = generate_dataset(
        GeneratorConfig(seed=42, days=21, output_dir=tmp_path)
    )
    for name in ("customers.csv", "products.csv", "orders.jsonl", "order_items.csv", "payments.jsonl"):
        assert (tmp_path / name).exists()

    customers = _read_csv(tmp_path / "customers.csv")
    products = _read_csv(tmp_path / "products.csv")
    orders = _read_jsonl(tmp_path / "orders.jsonl")
    items = _read_csv(tmp_path / "order_items.csv")
    payments = _read_jsonl(tmp_path / "payments.jsonl")

    assert manifest["row_counts"]["orders"] == len(orders)
    assert any(not row["customer_id"] for row in customers)
    assert any("@" not in row["email"] or row["email"].endswith("@") for row in customers)
    assert any(float(row["unit_price"]) < 0 for row in products)
    assert any(not row["order_id"] for row in orders)
    assert any(row["customer_id"].startswith("C9") for row in orders)
    assert any(row["currency"] not in {"USD", "EUR", "GBP"} for row in orders)
    order_ids = [row["order_id"] for row in orders if row["order_id"]]
    assert len(order_ids) != len(set(order_ids))
    assert any(int(row["quantity"]) < 0 for row in items)
    assert any(float(row["unit_price"]) < 0 for row in items)
    assert any(float(row["amount"]) < 0 for row in payments)

    dirty = manifest["dirty_injections"]
    assert dirty["late_arriving_status_updates"] > 0
    assert dirty["duplicate_order_ids"] > 0
    total_dirty = sum(dirty.values())
    total_rows = sum(manifest["row_counts"].values())
    dirty_share = total_dirty / total_rows
    assert 0.03 <= dirty_share <= 0.15
