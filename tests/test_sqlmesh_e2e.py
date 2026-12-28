from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    env["SQLMESH_RUNTIME_ENVIRONMENT"] = "ci"
    return subprocess.run(
        cmd,
        cwd=PROJECT_ROOT,
        env=env,
        check=False,
        text=True,
        capture_output=True,
    )


@pytest.mark.e2e
@pytest.mark.spark
def test_sqlmesh_duckdb_gold_marts() -> None:
    pipeline = _run([sys.executable, "-m", "lakehouse.pipeline", "--seed", "42"])
    assert pipeline.returncode == 0, pipeline.stdout + pipeline.stderr
    (PROJECT_ROOT / "data" / "warehouse").mkdir(parents=True, exist_ok=True)

    test = _run(["sqlmesh", "--paths", "warehouse", "test"])
    assert test.returncode == 0, test.stdout + test.stderr

    plan = _run(["sqlmesh", "--paths", "warehouse", "plan", "--auto-apply", "--no-prompts"])
    assert plan.returncode == 0, plan.stdout + plan.stderr

    audit = _run(["sqlmesh", "--paths", "warehouse", "audit"])
    assert audit.returncode == 0, audit.stdout + audit.stderr

    db_path = PROJECT_ROOT / "data" / "warehouse" / "lakehouse.duckdb"
    assert db_path.exists()
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        daily = con.execute(
            """
            SELECT COUNT(*) AS days,
                   SUM(completed_orders) AS completed_orders,
                   ROUND(SUM(net_revenue), 2) AS net_revenue
            FROM gold.mart_daily_revenue
            """
        ).fetchone()
        assert daily[0] >= 14
        assert daily[1] > 0
        assert daily[2] > 0

        orphans = con.execute(
            """
            SELECT COUNT(*)
            FROM gold.fct_orders f
            LEFT JOIN gold.dim_customers c
              ON f.customer_id = c.customer_id
            WHERE c.customer_id IS NULL
            """
        ).fetchone()[0]
        assert orphans == 0

        quality = json.loads(
            (PROJECT_ROOT / "data" / "quality" / "quality_report.json").read_text(encoding="utf-8")
        )
        assert quality["overall"]["quarantined_rows"] > 0
    finally:
        con.close()
