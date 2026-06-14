"""Bronze layer: pull NYC 311 records live from the Socrata API and land them as raw Delta.

Supports two sources:
  --source api      pull live from the NYC Open Data Socrata API (default)
  --source sample   read data/sample_311.json (offline demo / CI smoke test)
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

import requests

from .utils import get_logger, get_spark, load_config, read_watermark

log = get_logger("bronze")


def fetch_from_api(source_cfg: dict, since_watermark: str | None) -> list[dict]:
    """Page through the Socrata API and return raw records as a list of dicts.

    Incremental: when a watermark exists, only rows newer than it are requested via $where.
    """
    base = source_cfg["api_base"]
    page_size = int(source_cfg["page_size"])
    max_pages = int(source_cfg["max_pages"])
    select = ",".join(source_cfg["select_columns"])
    order_by = source_cfg["order_by"]

    headers = {}
    token = os.environ.get("SOCRATA_APP_TOKEN")
    if token:
        headers["X-App-Token"] = token

    records: list[dict] = []
    for page in range(max_pages):
        params = {
            "$select": select,
            "$order": f"{order_by} ASC",
            "$limit": page_size,
            "$offset": page * page_size,
        }
        if since_watermark:
            params["$where"] = f"{order_by} > '{since_watermark}'"

        log.info("Requesting page %d (offset=%d)", page, page * page_size)
        resp = requests.get(base, params=params, headers=headers, timeout=60)
        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break
        records.extend(batch)
        if len(batch) < page_size:
            break
    log.info("Fetched %d raw records from API", len(records))
    return records


def fetch_from_sample(path: str) -> list[dict]:
    with open(path, "r") as fh:
        records = json.load(fh)
    log.info("Loaded %d raw records from sample file %s", len(records), path)
    return records


def to_bronze_df(spark, records: list[dict], select_columns: list[str]):
    """Build a bronze DataFrame: all source fields as strings plus ingestion metadata.

    Keeping bronze as raw strings preserves the source exactly; typing happens in silver.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType([StructField(c, StringType(), True) for c in select_columns])
    # Normalize: ensure every record has every selected column (Socrata omits null fields)
    # and coerce to strings so bronze is a faithful raw-text copy regardless of source typing.
    normalized = [
        {c: (None if rec.get(c) is None else str(rec.get(c))) for c in select_columns}
        for rec in records
    ]
    df = spark.createDataFrame(normalized, schema=schema) if normalized else spark.createDataFrame([], schema)
    return (
        df.withColumn("_ingested_at", F.lit(datetime.now(timezone.utc).isoformat()))
        .withColumn("_source", F.lit("nyc_open_data_socrata"))
    )


def write_bronze(df, bronze_path: str) -> None:
    (
        df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(bronze_path)
    )
    log.info("Appended %d rows to bronze at %s", df.count(), bronze_path)


def run(source: str = "api", config_path: str = "config/pipeline_config.yaml") -> int:
    cfg = load_config(config_path)
    spark = get_spark("nyc311-bronze")
    watermark = read_watermark(cfg["lakehouse"]["state_path"])
    log.info("Incremental watermark: %s", watermark or "(none, full load)")

    if source == "sample":
        records = fetch_from_sample("data/sample_311.json")
    else:
        records = fetch_from_api(cfg["source"], watermark)

    if not records:
        log.info("No new records. Bronze is up to date.")
        return 0

    df = to_bronze_df(spark, records, cfg["source"]["select_columns"])
    write_bronze(df, cfg["lakehouse"]["bronze_path"])
    return df.count()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["api", "sample"], default="api")
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    args = parser.parse_args()
    run(args.source, args.config)
