# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: Clean, dedupe, and MERGE
# MAGIC Typecasts the raw layer, keeps the latest row per `unique_key`, and upserts into the
# MAGIC silver Delta table with `MERGE` so re-runs stay idempotent.

# COMMAND ----------
import sys; sys.path.append("..")
from src import transform
transform.run(config_path="../config/pipeline_config.yaml")
# COMMAND ----------
import yaml
cfg = yaml.safe_load(open("../config/pipeline_config.yaml"))
display(spark.read.format("delta").load(cfg["lakehouse"]["silver_path"]).limit(20))
