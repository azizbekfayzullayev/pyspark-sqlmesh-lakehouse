"""CLI entry point: generate -> bronze -> silver -> quality summary."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse.bronze import run_bronze
from lakehouse.config import (
    BRONZE_DIR,
    DATA_DIR,
    DEFAULT_BATCH_DATE,
    DEFAULT_DAYS,
    DEFAULT_SEED,
    DEFAULT_START_DATE,
    QUALITY_DIR,
    QUARANTINE_DIR,
    RAW_DIR,
    SILVER_DIR,
    WAREHOUSE_DIR,
)
from lakehouse.generate_data import GeneratorConfig, generate_dataset
from lakehouse.silver import run_silver
from lakehouse.spark import get_spark, stop_spark


def _print_quality_summary(report_path: Path) -> dict:
    report = json.loads(Path(report_path).read_text(encoding="utf-8"))
    overall = report["overall"]
    print("\n=== Data quality summary ===")
    print(
        f"overall: total={overall['total_rows']} valid={overall['valid_rows']} "
        f"quarantined={overall['quarantined_rows']} pass_rate={overall['pass_rate_pct']}%"
    )
    print(f"{'table':<14} {'total':>8} {'valid':>8} {'quarantine':>11} {'deduped':>8} {'pass%':>8}")
    for table, metrics in report["tables"].items():
        print(
            f"{table:<14} {metrics['total_rows']:>8} {metrics['valid_rows']:>8} "
            f"{metrics['quarantined_rows']:>11} {metrics['deduplicated_rows']:>8} "
            f"{metrics['pass_rate_pct']:>8}"
        )
    return report


def run_pipeline(
    seed: int = DEFAULT_SEED,
    days: int = DEFAULT_DAYS,
    start_date: str = DEFAULT_START_DATE,
    skip_generate: bool = False,
    raw_dir: Path | None = None,
    bronze_dir: Path | None = None,
    silver_dir: Path | None = None,
    quarantine_dir: Path | None = None,
    quality_dir: Path | None = None,
    batch_date: str = DEFAULT_BATCH_DATE,
) -> dict:
    raw_dir = Path(raw_dir or RAW_DIR)
    bronze_dir = Path(bronze_dir or BRONZE_DIR)
    silver_dir = Path(silver_dir or SILVER_DIR)
    quarantine_dir = Path(quarantine_dir or QUARANTINE_DIR)
    quality_dir = Path(quality_dir or QUALITY_DIR)
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    manifest = None
    if not skip_generate:
        print(f"Generating synthetic data (seed={seed}, days={days}) -> {raw_dir}")
        manifest = generate_dataset(
            GeneratorConfig(
                seed=seed,
                days=days,
                start_date=date.fromisoformat(start_date),
                output_dir=raw_dir,
            )
        )

    already_active = SparkSession.getActiveSession() is not None
    spark = get_spark("lakehouse-pipeline")
    try:
        print("Running Bronze ingestion...")
        bronze_counts = run_bronze(
            spark=spark, raw_dir=raw_dir, bronze_dir=bronze_dir, batch_date=batch_date
        )
        print("Running Silver validation, quarantine, and publish...")
        silver_result = run_silver(
            spark=spark,
            bronze_dir=bronze_dir,
            silver_dir=silver_dir,
            quarantine_dir=quarantine_dir,
            quality_dir=quality_dir,
        )
    finally:
        if not already_active:
            stop_spark(spark)

    report = _print_quality_summary(Path(silver_result["quality_report"]))
    return {
        "manifest": manifest,
        "bronze_counts": bronze_counts,
        "quality_report": report,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the lakehouse pipeline: generate -> bronze -> silver -> quality summary."
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS)
    parser.add_argument("--start-date", default=DEFAULT_START_DATE)
    parser.add_argument("--batch-date", default=DEFAULT_BATCH_DATE)
    parser.add_argument("--skip-generate", action="store_true")
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--bronze-dir", type=Path, default=BRONZE_DIR)
    parser.add_argument("--silver-dir", type=Path, default=SILVER_DIR)
    parser.add_argument("--quarantine-dir", type=Path, default=QUARANTINE_DIR)
    parser.add_argument("--quality-dir", type=Path, default=QUALITY_DIR)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    run_pipeline(
        seed=args.seed,
        days=args.days,
        start_date=args.start_date,
        skip_generate=args.skip_generate,
        raw_dir=args.raw_dir,
        bronze_dir=args.bronze_dir,
        silver_dir=args.silver_dir,
        quarantine_dir=args.quarantine_dir,
        quality_dir=args.quality_dir,
        batch_date=args.batch_date,
    )


if __name__ == "__main__":
    main()
