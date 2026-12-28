"""Deterministic synthetic e-commerce data generator with controlled dirty records."""

from __future__ import annotations

import argparse
import csv
import json
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

from lakehouse.config import (
    DEFAULT_DAYS,
    DEFAULT_SEED,
    DEFAULT_START_DATE,
    RAW_DIR,
    VALID_CATEGORIES,
    VALID_CHANNELS,
    VALID_CURRENCIES,
    VALID_ORDER_STATUSES,
    VALID_PAYMENT_METHODS,
    VALID_PAYMENT_STATUSES,
)

FIRST_NAMES = (
    "Aziz", "Malika", "Jasur", "Nodira", "Bekzod", "Dilnoza", "Sardor", "Madina",
    "James", "Emma", "Liam", "Olivia", "Noah", "Ava", "Sofia", "Lucas",
)
LAST_NAMES = (
    "Karimov", "Rahimova", "Tursunov", "Yusupova", "Aliyev", "Saidova",
    "Smith", "Johnson", "Garcia", "Muller", "Rossi", "Khan",
)
CITIES = {
    "UZ": ("Tashkent", "Samarkand", "Bukhara"),
    "US": ("Austin", "Seattle", "Chicago"),
    "DE": ("Berlin", "Munich", "Hamburg"),
    "GB": ("London", "Manchester", "Bristol"),
}
SUBCATEGORIES = {
    "electronics": ("phones", "laptops", "audio"),
    "home": ("kitchen", "furniture", "lighting"),
    "apparel": ("shoes", "outerwear", "accessories"),
    "beauty": ("skincare", "fragrance", "haircare"),
    "sports": ("fitness", "outdoor", "cycling"),
}


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = DEFAULT_SEED
    days: int = DEFAULT_DAYS
    start_date: date = date.fromisoformat(DEFAULT_START_DATE)
    n_customers: int = 240
    n_products: int = 48
    output_dir: Path = RAW_DIR
    dirty_rate: float = 0.04


def _iso(dt: datetime) -> str:
    return dt.replace(tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_csv(path: Path, rows: Iterable[dict[str, Any]], fieldnames: list[str]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


def _write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=True) + "\n")
            count += 1
    return count


def generate_dataset(config: GeneratorConfig | None = None) -> dict[str, Any]:
    """Generate a reproducible multi-table e-commerce extract into ``output_dir``."""
    cfg = config or GeneratorConfig()
    rng = random.Random(cfg.seed)
    start = cfg.start_date
    end = start + timedelta(days=cfg.days - 1)

    customers = _generate_customers(rng, cfg, start)
    products = _generate_products(rng, cfg, start)
    orders, order_items, payments = _generate_orders(rng, cfg, customers, products, start, end)

    dirty_stats = _inject_dirty_records(rng, cfg, customers, products, orders, order_items, payments)

    output_dir = Path(cfg.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    counts = {
        "customers": _write_csv(
            output_dir / "customers.csv",
            customers,
            [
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
        ),
        "products": _write_csv(
            output_dir / "products.csv",
            products,
            [
                "product_id",
                "product_name",
                "category",
                "subcategory",
                "unit_price",
                "currency",
                "updated_at",
            ],
        ),
        "orders": _write_jsonl(output_dir / "orders.jsonl", orders),
        "order_items": _write_csv(
            output_dir / "order_items.csv",
            order_items,
            [
                "order_item_id",
                "order_id",
                "product_id",
                "quantity",
                "unit_price",
                "discount_pct",
                "updated_at",
            ],
        ),
        "payments": _write_jsonl(output_dir / "payments.jsonl", payments),
    }

    manifest = {
        "seed": cfg.seed,
        "days": cfg.days,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "dirty_rate_target": cfg.dirty_rate,
        "row_counts": counts,
        "dirty_injections": dirty_stats,
    }
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def _generate_customers(
    rng: random.Random, cfg: GeneratorConfig, start: date
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for i in range(1, cfg.n_customers + 1):
        country = rng.choice(list(CITIES))
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        signup = start - timedelta(days=rng.randint(10, 400))
        updated = datetime.combine(signup, datetime.min.time()) + timedelta(hours=rng.randint(8, 20))
        rows.append(
            {
                "customer_id": f"C{i:05d}",
                "first_name": first,
                "last_name": last,
                "email": f"{first.lower()}.{last.lower()}{i}@example.com",
                "country": country,
                "city": rng.choice(CITIES[country]),
                "signup_date": signup.isoformat(),
                "updated_at": _iso(updated),
                "is_active": "true" if rng.random() > 0.08 else "false",
            }
        )
    return rows


def _generate_products(
    rng: random.Random, cfg: GeneratorConfig, start: date
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for i in range(1, cfg.n_products + 1):
        category = VALID_CATEGORIES[(i - 1) % len(VALID_CATEGORIES)]
        updated = datetime.combine(start - timedelta(days=30), datetime.min.time()) + timedelta(
            hours=i
        )
        rows.append(
            {
                "product_id": f"P{i:04d}",
                "product_name": f"{category.title()} Item {i:02d}",
                "category": category,
                "subcategory": rng.choice(SUBCATEGORIES[category]),
                "unit_price": f"{rng.uniform(8.5, 420.0):.2f}",
                "currency": rng.choice(VALID_CURRENCIES),
                "updated_at": _iso(updated),
            }
        )
    return rows


def _generate_orders(
    rng: random.Random,
    cfg: GeneratorConfig,
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    start: date,
    end: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    orders: list[dict[str, Any]] = []
    items: list[dict[str, Any]] = []
    payments: list[dict[str, Any]] = []
    order_seq = 1
    item_seq = 1
    payment_seq = 1
    customer_ids = [c["customer_id"] for c in customers]
    day = start
    while day <= end:
        n_orders = rng.randint(38, 62)
        for _ in range(n_orders):
            customer_id = rng.choice(customer_ids)
            hour = rng.randint(7, 22)
            minute = rng.randint(0, 59)
            order_ts = datetime(day.year, day.month, day.day, hour, minute, rng.randint(0, 59))
            status = rng.choices(
                VALID_ORDER_STATUSES,
                weights=(8, 12, 15, 50, 8, 7),
                k=1,
            )[0]
            currency = rng.choice(VALID_CURRENCIES)
            order_id = f"O{order_seq:06d}"
            orders.append(
                {
                    "order_id": order_id,
                    "customer_id": customer_id,
                    "order_ts": _iso(order_ts),
                    "order_date": day.isoformat(),
                    "status": status,
                    "currency": currency,
                    "channel": rng.choice(VALID_CHANNELS),
                    "updated_at": _iso(order_ts + timedelta(minutes=rng.randint(5, 180))),
                }
            )
            n_items = rng.randint(1, 4)
            order_total = 0.0
            chosen_products = rng.sample(products, k=min(n_items, len(products)))
            for product in chosen_products:
                qty = rng.randint(1, 3)
                price = float(product["unit_price"])
                discount = rng.choice((0.0, 0.0, 0.0, 0.05, 0.10, 0.15))
                items.append(
                    {
                        "order_item_id": f"OI{item_seq:07d}",
                        "order_id": order_id,
                        "product_id": product["product_id"],
                        "quantity": str(qty),
                        "unit_price": f"{price:.2f}",
                        "discount_pct": f"{discount:.2f}",
                        "updated_at": _iso(order_ts + timedelta(minutes=2)),
                    }
                )
                order_total += qty * price * (1.0 - discount)
                item_seq += 1
            pay_status = {
                "pending": "authorized",
                "paid": "captured",
                "shipped": "captured",
                "completed": "captured",
                "cancelled": "failed",
                "refunded": "refunded",
            }[status]
            payments.append(
                {
                    "payment_id": f"PAY{payment_seq:06d}",
                    "order_id": order_id,
                    "payment_method": rng.choice(VALID_PAYMENT_METHODS),
                    "amount": f"{order_total:.2f}",
                    "currency": currency,
                    "payment_status": pay_status,
                    "paid_at": _iso(order_ts + timedelta(minutes=rng.randint(1, 40))),
                    "updated_at": _iso(order_ts + timedelta(minutes=rng.randint(41, 90))),
                }
            )
            order_seq += 1
            payment_seq += 1
        day += timedelta(days=1)
    return orders, items, payments


def _inject_dirty_records(
    rng: random.Random,
    cfg: GeneratorConfig,
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    order_items: list[dict[str, Any]],
    payments: list[dict[str, Any]],
) -> dict[str, int]:
    """Inject a controlled ~3-5% dirty-record mix without breaking reproducibility."""
    stats = {
        "duplicate_order_ids": 0,
        "late_arriving_status_updates": 0,
        "null_primary_keys": 0,
        "negative_unit_prices": 0,
        "negative_quantities": 0,
        "orphan_customer_ids": 0,
        "malformed_emails": 0,
        "malformed_currency_codes": 0,
        "negative_payment_amounts": 0,
        "orphan_order_items": 0,
    }

    n_late = max(10, int(len(orders) * 0.018))
    for order in rng.sample(orders, k=min(n_late, len(orders))):
        later = dict(order)
        later["status"] = "completed" if order["status"] != "completed" else "refunded"
        later_ts = datetime.strptime(order["updated_at"], "%Y-%m-%dT%H:%M:%SZ") + timedelta(hours=6)
        later["updated_at"] = _iso(later_ts)
        orders.append(later)
        stats["late_arriving_status_updates"] += 1

    n_dup = max(8, int(len(orders) * 0.012))
    for order in rng.sample(orders[: max(1, len(orders) - n_late)], k=min(n_dup, len(orders))):
        clone = dict(order)
        orders.append(clone)
        stats["duplicate_order_ids"] += 1

    n_null_orders = max(5, int(len(orders) * 0.008))
    for order in rng.sample(orders[: len(orders) - n_late - n_dup], k=n_null_orders):
        dirty = dict(order)
        dirty["order_id"] = ""
        orders.append(dirty)
        stats["null_primary_keys"] += 1

    n_null_customers = max(3, int(len(customers) * 0.015))
    for customer in rng.sample(customers, k=n_null_customers):
        dirty = dict(customer)
        dirty["customer_id"] = ""
        customers.append(dirty)
        stats["null_primary_keys"] += 1

    n_email = max(8, int(len(customers) * 0.05))
    for customer in rng.sample(customers[: cfg.n_customers], k=n_email):
        customer["email"] = rng.choice(("not-an-email", "missing-at.example.com", "bad@", "@nouser.com"))
        stats["malformed_emails"] += 1

    n_orphan = max(10, int(len(orders) * 0.015))
    for order in rng.sample(orders[: max(1, len(orders) - n_late - n_dup - n_null_orders)], k=n_orphan):
        dirty = dict(order)
        dirty["order_id"] = f"O9{rng.randint(10000, 99999)}"
        dirty["customer_id"] = f"C9{rng.randint(1000, 9999)}"
        orders.append(dirty)
        stats["orphan_customer_ids"] += 1

    n_currency = max(6, int(len(orders) * 0.012))
    for order in rng.sample(orders[: max(1, len(orders) - n_late)], k=n_currency):
        dirty = dict(order)
        dirty["order_id"] = f"O8{rng.randint(10000, 99999)}"
        dirty["currency"] = rng.choice(("US", "usd", "BTC", "EURO", ""))
        orders.append(dirty)
        stats["malformed_currency_codes"] += 1

    n_neg_price = max(6, int(len(order_items) * 0.015))
    for item in rng.sample(order_items, k=n_neg_price):
        dirty = dict(item)
        dirty["order_item_id"] = f"OI9{rng.randint(100000, 999999)}"
        dirty["unit_price"] = f"{-abs(float(item['unit_price'])):.2f}"
        order_items.append(dirty)
        stats["negative_unit_prices"] += 1

    n_neg_qty = max(6, int(len(order_items) * 0.012))
    for item in rng.sample(order_items[: max(1, len(order_items) - n_neg_price)], k=n_neg_qty):
        dirty = dict(item)
        dirty["order_item_id"] = f"OI8{rng.randint(100000, 999999)}"
        dirty["quantity"] = str(-rng.randint(1, 4))
        order_items.append(dirty)
        stats["negative_quantities"] += 1

    n_orphan_items = max(6, int(len(order_items) * 0.010))
    for item in rng.sample(order_items[: max(1, len(order_items) - n_neg_price - n_neg_qty)], k=n_orphan_items):
        dirty = dict(item)
        dirty["order_item_id"] = f"OI7{rng.randint(100000, 999999)}"
        dirty["order_id"] = f"O7{rng.randint(10000, 99999)}"
        order_items.append(dirty)
        stats["orphan_order_items"] += 1

    n_neg_pay = max(6, int(len(payments) * 0.012))
    for payment in rng.sample(payments, k=n_neg_pay):
        dirty = dict(payment)
        dirty["payment_id"] = f"PAY9{rng.randint(10000, 99999)}"
        dirty["amount"] = f"{-abs(float(payment['amount'])):.2f}"
        payments.append(dirty)
        stats["negative_payment_amounts"] += 1

    n_prod_price = max(2, int(len(products) * 0.04))
    for product in rng.sample(products, k=n_prod_price):
        dirty = dict(product)
        dirty["product_id"] = f"P9{rng.randint(100, 999)}"
        dirty["unit_price"] = f"{-abs(float(product['unit_price'])):.2f}"
        products.append(dirty)
        stats["negative_unit_prices"] += 1

    rng.shuffle(orders)
    rng.shuffle(order_items)
    rng.shuffle(payments)
    rng.shuffle(customers)
    rng.shuffle(products)
    return stats


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate deterministic synthetic lakehouse data.")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS)
    parser.add_argument("--start-date", default=DEFAULT_START_DATE)
    parser.add_argument("--output-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--customers", type=int, default=240)
    parser.add_argument("--products", type=int, default=48)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> dict[str, Any]:
    args = parse_args(argv)
    manifest = generate_dataset(
        GeneratorConfig(
            seed=args.seed,
            days=args.days,
            start_date=date.fromisoformat(args.start_date),
            n_customers=args.customers,
            n_products=args.products,
            output_dir=args.output_dir,
        )
    )
    print(json.dumps(manifest, indent=2))
    return manifest


if __name__ == "__main__":
    main()
