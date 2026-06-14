"""Tests for the pure transformation, aggregation, and data-quality logic.

These run on plain Spark (no Delta required), so they verify the core compute logic
anywhere. Run with `pytest` or directly: `python tests/test_transform.py`.
"""
import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from pyspark.sql import SparkSession

from src import aggregate, data_quality, ingest, transform
from src.utils import load_config


def _spark():
    return (
        SparkSession.builder.appName("tests")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def _silver(spark):
    cfg = load_config("config/pipeline_config.yaml")
    records = json.load(open("data/sample_311.json"))
    bronze = ingest.to_bronze_df(spark, records, cfg["source"]["select_columns"])
    return cfg, bronze, transform.build_silver(bronze)


def test_pipeline_logic():
    spark = _spark()
    cfg, bronze, silver = _silver(spark)
    rows = {r["unique_key"]: r for r in silver.collect()}

    # Null-key row is dropped: 28 base keys + 1 duplicate (collapsed) + 1 null (dropped) = 28.
    assert silver.count() == 28, f"expected 28 silver rows, got {silver.count()}"

    # Duplicate key collapses to a single, latest-wins row.
    assert silver.filter(silver.unique_key == "61000005").count() == 1
    assert rows["61000005"]["status"] == "CLOSED", "later duplicate should win"

    # Blank borough standardizes to UNSPECIFIED.
    assert rows["61000010"]["borough"] == "UNSPECIFIED"

    # Derived resolution_hours is populated for closed requests.
    assert rows["61000005"]["resolution_hours"] is not None

    # Gold aggregates produce rows.
    assert aggregate.daily_complaints_by_borough(silver).count() > 0
    assert aggregate.agency_load(silver).count() > 0

    # Data-quality gate passes on clean silver.
    report = data_quality.run_checks(silver, cfg)
    assert report.passed, [(r.name, r.detail) for r in report.results if not r.passed]

    spark.stop()
    print("All assertions passed.")


if __name__ == "__main__":
    test_pipeline_logic()
