# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Data Quality Gate
# MAGIC Validates the silver table. Raises on critical failures so a bad batch never reaches gold.

# COMMAND ----------
import sys; sys.path.append("..")
from src import data_quality
report = data_quality.run(config_path="../config/pipeline_config.yaml")
for r in report.results:
    print(f"{r.name:24} {'PASS' if r.passed else 'FAIL'}  {r.detail}")
