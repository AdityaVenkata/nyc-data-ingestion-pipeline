"""Silver layer: clean and typecast raw bronze data, then idempotently MERGE into silver.

The transformation logic (`clean_bronze`, `dedupe_latest`) is written as pure
DataFrame -> DataFrame functions so it is unit-testable without Delta or any IO.
`upsert_silver` is the thin Delta MERGE wrapper that makes re-runs idempotent.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .utils import get_logger, get_spark, load_config

log = get_logger("silver")


def clean_bronze(df: DataFrame) -> DataFrame:
    """Typecast, trim, and standardize raw string columns into a typed silver shape."""
    cleaned = (
        df.withColumn("unique_key", F.trim(F.col("unique_key")))
        .withColumn("created_date", F.to_timestamp("created_date"))
        .withColumn("closed_date", F.to_timestamp("closed_date"))
        .withColumn("agency", F.upper(F.trim(F.col("agency"))))
        .withColumn("agency_name", F.trim(F.col("agency_name")))
        .withColumn("complaint_type", F.trim(F.col("complaint_type")))
        .withColumn("descriptor", F.trim(F.col("descriptor")))
        .withColumn(
            "borough",
            F.when(F.trim(F.col("borough")) == "", F.lit("UNSPECIFIED"))
            .otherwise(F.upper(F.trim(F.col("borough")))),
        )
        .withColumn("incident_zip", F.trim(F.col("incident_zip")))
        .withColumn("city", F.initcap(F.trim(F.col("city"))))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .withColumn("latitude", F.col("latitude").cast("double"))
        .withColumn("longitude", F.col("longitude").cast("double"))
        .withColumn(
            "resolution_hours",
            F.round((F.col("closed_date").cast("long") - F.col("created_date").cast("long")) / 3600.0, 2),
        )
    )
    # Drop rows without a primary key or a valid created_date; they cannot be modeled.
    return cleaned.filter(F.col("unique_key").isNotNull() & (F.col("unique_key") != "") & F.col("created_date").isNotNull())


def dedupe_latest(df: DataFrame, key: str = "unique_key", order_col: str = "created_date") -> DataFrame:
    """Keep one row per key: the most recent by `order_col` (and ingestion time as tiebreaker)."""
    tiebreak = F.col("_ingested_at") if "_ingested_at" in df.columns else F.lit(None)
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last(), tiebreak.desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def build_silver(df: DataFrame) -> DataFrame:
    """Full pure transformation: clean then dedupe. Returns the batch ready to upsert."""
    return dedupe_latest(clean_bronze(df))


def upsert_silver(spark, batch_df: DataFrame, silver_path: str, key: str = "unique_key") -> None:
    """Idempotent upsert into the silver Delta table using MERGE.

    On first run the table is created; thereafter matched keys are updated and new keys
    inserted, so re-running the same batch produces no duplicates.
    """
    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(spark, silver_path):
        target = DeltaTable.forPath(spark, silver_path)
        (
            target.alias("t")
            .merge(batch_df.alias("s"), f"t.{key} = s.{key}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        log.info("MERGE complete into silver at %s", silver_path)
    else:
        batch_df.write.format("delta").mode("overwrite").save(silver_path)
        log.info("Initialized silver Delta table at %s", silver_path)


def run(config_path: str = "config/pipeline_config.yaml") -> None:
    cfg = load_config(config_path)
    spark = get_spark("nyc311-silver")
    bronze = spark.read.format("delta").load(cfg["lakehouse"]["bronze_path"])
    batch = build_silver(bronze)
    upsert_silver(spark, batch, cfg["lakehouse"]["silver_path"], cfg["keys"]["primary_key"])

    # Advance the watermark to the newest created_date now in silver.
    from .utils import write_watermark

    silver = spark.read.format("delta").load(cfg["lakehouse"]["silver_path"])
    max_ts = silver.agg(F.max("created_date").alias("m")).collect()[0]["m"]
    if max_ts is not None:
        write_watermark(cfg["lakehouse"]["state_path"], max_ts.strftime("%Y-%m-%dT%H:%M:%S"))
        log.info("Watermark advanced to %s", max_ts)


if __name__ == "__main__":
    run()
