# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold: Business Aggregates
# MAGIC Recomputes serving tables from silver: daily complaints by borough, and agency load.

# COMMAND ----------
import sys; sys.path.append("..")
from src import aggregate
aggregate.run(config_path="../config/pipeline_config.yaml")
# COMMAND ----------
import yaml
cfg = yaml.safe_load(open("../config/pipeline_config.yaml"))
gold = cfg["lakehouse"]["gold_path"]
display(spark.read.format("delta").load(f"{gold}/daily_complaints_by_borough"))
# COMMAND ----------
display(spark.read.format("delta").load(f"{gold}/agency_load"))
