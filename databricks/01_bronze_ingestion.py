# Databricks notebook source
# Purpose: read raw CSV extracts from ADLS landing and persist Bronze Delta tables.
# Configure these paths as job parameters or widgets in your workspace.

dbutils.widgets.text("landing_path", "abfss://landing@<storage-account>.dfs.core.windows.net/retail")
dbutils.widgets.text("bronze_path", "abfss://bronze@<storage-account>.dfs.core.windows.net/retail")

landing_path = dbutils.widgets.get("landing_path")
bronze_path = dbutils.widgets.get("bronze_path")

from pyspark.sql import functions as F

datasets = ["customers", "products", "orders"]

for dataset in datasets:
    source_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{landing_path}/{dataset}.csv")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    (source_df.write
        .format("delta")
        .mode("append")
        .save(f"{bronze_path}/{dataset}"))

# In a deployed pipeline, add a batch/run identifier and an idempotent strategy
# (for example, overwrite a run partition or MERGE by business key).
