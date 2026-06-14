"""Gold layer: business-level aggregates built from silver. Recomputed each run.

Aggregation logic is pure (DataFrame -> DataFrame) so it is testable without IO.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .utils import get_logger, get_spark, load_config

log = get_logger("gold")


def daily_complaints_by_borough(silver: DataFrame) -> DataFrame:
    """Daily count of requests by borough and complaint type."""
    return (
        silver.withColumn("request_date", F.to_date("created_date"))
        .groupBy("request_date", "borough", "complaint_type")
        .agg(F.count("*").alias("request_count"))
        .orderBy("request_date", "borough")
    )


def agency_load(silver: DataFrame) -> DataFrame:
    """Per-agency volume and average resolution time for closed requests."""
    return (
        silver.groupBy("agency", "agency_name")
        .agg(
            F.count("*").alias("total_requests"),
            F.sum(F.when(F.col("status") == "CLOSED", 1).otherwise(0)).alias("closed_requests"),
            F.round(F.avg("resolution_hours"), 2).alias("avg_resolution_hours"),
        )
        .orderBy(F.col("total_requests").desc())
    )


def write_gold(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    log.info("Wrote gold table to %s (%d rows)", path, df.count())


def run(config_path: str = "config/pipeline_config.yaml") -> None:
    cfg = load_config(config_path)
    spark = get_spark("nyc311-gold")
    silver = spark.read.format("delta").load(cfg["lakehouse"]["silver_path"])
    gold_root = cfg["lakehouse"]["gold_path"]
    write_gold(daily_complaints_by_borough(silver), f"{gold_root}/daily_complaints_by_borough")
    write_gold(agency_load(silver), f"{gold_root}/agency_load")


if __name__ == "__main__":
    run()
