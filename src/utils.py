"""Shared utilities: Spark/Delta session, config loading, logging, and watermark state."""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

import yaml

LOG_FORMAT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"


def get_logger(name: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    return logging.getLogger(name)


def load_config(path: str = "config/pipeline_config.yaml") -> dict:
    with open(path, "r") as fh:
        return yaml.safe_load(fh)


def get_spark(app_name: str = "nyc311-pipeline"):
    """Build a Spark session with Delta Lake enabled.

    On Databricks, Delta is built in and this just returns the active session.
    Locally, Spark pulls the matching delta-spark package from Maven on first run
    (requires internet). Set the DELTA_PACKAGE env var to pin a version if needed.
    """
    from pyspark.sql import SparkSession

    # If we are on Databricks, a session already exists with Delta configured.
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    delta_pkg = os.environ.get("DELTA_PACKAGE", "io.delta:delta-spark_2.13:4.0.0")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.jars.packages", delta_pkg)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
    )
    return builder.getOrCreate()


def read_watermark(state_path: str) -> str | None:
    """Return the last processed watermark value, or None on first run."""
    if not os.path.exists(state_path):
        return None
    try:
        with open(state_path, "r") as fh:
            return json.load(fh).get("watermark")
    except (json.JSONDecodeError, OSError):
        return None


def write_watermark(state_path: str, watermark: str) -> None:
    os.makedirs(os.path.dirname(state_path), exist_ok=True)
    with open(state_path, "w") as fh:
        json.dump(
            {"watermark": watermark, "updated_at": datetime.now(timezone.utc).isoformat()},
            fh,
            indent=2,
        )
