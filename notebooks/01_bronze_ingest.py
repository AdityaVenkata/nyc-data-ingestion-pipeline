# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze: Ingest NYC 311 from the Socrata API
# MAGIC Pulls new records (incremental by `created_date` watermark) and appends them as raw Delta.

# COMMAND ----------
# MAGIC %pip install requests pyyaml
# COMMAND ----------
dbutils.widgets.dropdown("source", "api", ["api", "sample"])
import sys; sys.path.append("..")        # repo root when run from a Databricks Git folder
from src import ingest
# COMMAND ----------
rows = ingest.run(source=dbutils.widgets.get("source"), config_path="../config/pipeline_config.yaml")
print(f"Bronze rows ingested this run: {rows}")
# COMMAND ----------
# MAGIC %md Inspect the freshly landed raw layer.
# COMMAND ----------
import yaml
cfg = yaml.safe_load(open("../config/pipeline_config.yaml"))
display(spark.read.format("delta").load(cfg["lakehouse"]["bronze_path"]).limit(20))
