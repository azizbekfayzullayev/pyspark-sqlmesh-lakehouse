"""Local SparkSession factory tuned for laptop and CI runs."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def _session_is_alive(spark: SparkSession | None) -> bool:
    if spark is None:
        return False
    try:
        return not spark.sparkContext._jsc.sc().isStopped()
    except Exception:
        return False


def get_spark(app_name: str = "pyspark-sqlmesh-lakehouse") -> SparkSession:
    """Return a local SparkSession with deterministic, CI-friendly settings."""
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    active = SparkSession.getActiveSession()
    if _session_is_alive(active):
        return active
    SparkSession._instantiatedSession = None
    SparkSession._activeSession = None
    builder = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.warehouse.dir", os.environ.get("SPARK_WAREHOUSE_DIR", "/tmp/spark-warehouse"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def stop_spark(spark: SparkSession | None) -> None:
    if spark is not None:
        spark.stop()
