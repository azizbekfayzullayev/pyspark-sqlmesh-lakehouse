# PySpark + SQLMesh Medallion Lakehouse

[![CI](https://github.com/azizbekfayzullayev/pyspark-sqlmesh-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/azizbekfayzullayev/pyspark-sqlmesh-lakehouse/actions/workflows/ci.yml)

End-to-end e-commerce Medallion Lakehouse built with **PySpark**, **SQLMesh**, and **DuckDB**, with production deployment blueprints for **Azure Data Factory (ADF)**, **Databricks**, **Snowflake**, and **Azure SQL**. PySpark builds Bronze and Silver with explicit schemas, rule-based quarantine, and structured data-quality reporting; SQLMesh builds an incremental Gold star schema with audits and unit tests that runs locally with zero cloud credentials.

The local path is fully reproducible (`--seed 42`) and is the same flow CI executes: generate dirty source data, ingest, validate, publish Silver, then test / plan / audit the warehouse.

## Architecture

```mermaid
flowchart LR
  raw["Raw JSONL / CSV<br/>data/raw"] --> bronze["PySpark Bronze<br/>explicit schemas + lineage"]
  bronze --> validate["Validation engine<br/>keys, enums, RI, amounts"]
  validate --> quarantine["Quarantine<br/>data/quarantine"]
  validate --> silver["Silver Parquet<br/>typed + deduplicated"]
  silver --> staging["SQLMesh staging views"]
  staging --> gold["Gold star schema<br/>dims + fct_orders + mart_daily_revenue"]
  gold --> duck["DuckDB local warehouse"]
  gold --> bi["BI / Azure SQL views"]
  gold --> snowflake["Snowflake gateway"]
  gold --> databricks["Databricks gateway"]
```

| Layer | Engine | Output |
| --- | --- | --- |
| Raw | Deterministic generator | `data/raw/` CSV + JSONL, 21 days, ~3.7% dirty records |
| Bronze | PySpark | Parquet + `_ingested_at`, `_source_file`, `_batch_date` |
| Quality | PySpark rules | `data/quarantine/<table>/` + `data/quality/quality_report.json` |
| Silver | PySpark | Clean Parquet under `data/silver/` |
| Gold | SQLMesh | `dim_customers`, `dim_products`, `dim_date`, `fct_orders`, `mart_daily_revenue` |

Dirty records injected on purpose: duplicate `order_id`s, null primary keys, negative prices/quantities/payments, orphan foreign keys, malformed emails and currency codes, and late-arriving status updates. Deduplication keeps the latest `updated_at` with `row_number()`.

## Quickstart

Requires Python 3.11+ and Java 17.

```bash
make install
source .venv/bin/activate
python -m lakehouse.pipeline --seed 42
sqlmesh --paths warehouse test
sqlmesh --paths warehouse plan --auto-apply --no-prompts
sqlmesh --paths warehouse audit
```

One-shot local run:

```bash
make install
make run
make test
```

Useful targets: `make pipeline`, `make warehouse`, `make clean`.

## Verified sample output

Numbers below are from a real local run of `python -m lakehouse.pipeline --seed 42` followed by SQLMesh plan + audit on DuckDB.

### Pipeline quality (`data/quality/quality_report.json`)

| Table | Total | Valid | Quarantined | Deduped | Pass rate |
| --- | ---: | ---: | ---: | ---: | ---: |
| customers | 243 | 228 | 15 | 0 | 93.83% |
| products | 50 | 48 | 2 | 0 | 96.00% |
| orders | 1,132 | 1,020 | 81 | 31 | 90.11% |
| order_items | 2,792 | 2,564 | 228 | 0 | 91.83% |
| payments | 1,076 | 1,018 | 58 | 0 | 94.61% |
| **overall** | **5,293** | **4,878** | **384** | **31** | **92.16%** |

Top rejection reasons: orphan `order_id` on items (161), orphan `customer_id` (62), non-positive item prices (40), non-positive quantities (32), malformed emails (12), invalid currency (11).

### Gold marts

| Model | Rows |
| --- | ---: |
| `gold.dim_customers` | 228 |
| `gold.dim_products` | 48 |
| `gold.dim_date` | 92 |
| `gold.fct_orders` | 2,564 |
| `gold.mart_daily_revenue` | 21 |

21-day totals: gross revenue **882,499.48**, net revenue **838,221.97**, completed orders **773**, average AOV **1,086.36**. Referential integrity check: **0** `fct_orders` rows missing a `dim_customers` key.

Top daily revenue:

| revenue_date | gross_revenue | net_revenue | completed_orders | aov | refund_rate | new | returning |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-10 | 57,848.70 | 54,745.57 | 49 | 1,117.26 | 0.0339 | 11 | 33 |
| 2026-12-15 | 52,235.98 | 49,512.06 | 46 | 1,076.35 | 0.0185 | 6 | 34 |
| 2026-12-05 | 50,056.85 | 47,415.08 | 40 | 1,185.38 | 0.0833 | 19 | 16 |
| 2026-12-12 | 49,658.81 | 46,896.98 | 41 | 1,143.83 | 0.0769 | 7 | 30 |
| 2026-12-09 | 46,885.21 | 44,628.89 | 49 | 910.79 | 0.0500 | 13 | 33 |

SQLMesh: 2 unit tests passed, plan applied, **28/28 audits passed**.

## Repository layout

```
src/lakehouse/          generator, Bronze, validation, Silver, CLI
warehouse/              SQLMesh project (DuckDB local gateway)
  models/staging/       Silver Parquet views
  models/gold/          star schema + daily revenue mart
  audits/               positive revenue, line amounts, customer RI
  tests/                YAML unit tests for fct_orders and mart_daily_revenue
infra/                  ADF pipeline, Databricks Asset Bundle, Azure SQL views
tests/                  pytest unit + Spark + SQLMesh end-to-end
```

## Cloud deployment

Local development never needs cloud credentials. Production wiring lives in `infra/` and `.env.example`.

- **Azure Data Factory** (`infra/azure_data_factory/medallion_pipeline.json`): land raw files, run the Databricks Bronze/Silver notebook, refresh SQLMesh Gold, upsert `mart_daily_revenue` into Azure SQL.
- **Databricks** (`infra/databricks/databricks.yml`): Asset Bundle job for generate → PySpark Bronze/Silver → SQLMesh Gold on a SQL warehouse.
- **Snowflake / Databricks SQLMesh gateways**: commented in `warehouse/config.yaml` and driven by `${SNOWFLAKE_ACCOUNT}`, `${DATABRICKS_HOST}`, and related env vars. No tokens are stored in git.
- **Azure SQL** (`infra/azure_sql/gold_views.sql`): serving tables and BI views (`vw_daily_revenue`, `vw_customer_360`, `vw_revenue_last_14_days`).

Copy `.env.example` to `.env` only when promoting beyond DuckDB.

## Testing

```bash
pytest -v
python -m lakehouse.pipeline --seed 42
sqlmesh --paths warehouse test
sqlmesh --paths warehouse plan --auto-apply --no-prompts
sqlmesh --paths warehouse audit
```

GitHub Actions (`.github/workflows/ci.yml`) runs the same sequence on Python 3.11 and Temurin Java 17.

## License

MIT © 2026 Azizbek Fayzullayev
