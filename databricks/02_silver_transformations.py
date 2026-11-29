# Databricks notebook source
# Purpose: clean source data, enforce types, deduplicate order lines and quarantine invalid rows.

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze_path = "abfss://bronze@<storage-account>.dfs.core.windows.net/retail"
silver_path = "abfss://silver@<storage-account>.dfs.core.windows.net/retail"

customers = spark.read.format("delta").load(f"{bronze_path}/customers")
products = spark.read.format("delta").load(f"{bronze_path}/products")
orders = spark.read.format("delta").load(f"{bronze_path}/orders")

customers_clean = (
    customers
    .withColumn("customer_id", F.trim("customer_id"))
    .withColumn("customer_name", F.initcap(F.trim("customer_name")))
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("region", F.upper(F.trim("region")))
    .withColumn("signup_date", F.to_date("signup_date"))
    .filter(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
)

products_clean = (
    products
    .withColumn("product_id", F.trim("product_id"))
    .withColumn("product_name", F.trim("product_name"))
    .withColumn("category", F.initcap(F.trim("category")))
    .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
    .withColumn("is_active", F.col("is_active").cast("boolean"))
    .filter(F.col("product_id").isNotNull() & F.col("unit_price").isNotNull())
)

orders_typed = (
    orders
    .withColumn("order_id", F.trim("order_id"))
    .withColumn("order_line_id", F.col("order_line_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
    .withColumn("discount_pct", F.col("discount_pct").cast("decimal(5,4)"))
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

valid_condition = (
    F.col("order_id").isNotNull() &
    F.col("order_line_id").isNotNull() &
    F.col("customer_id").isNotNull() &
    F.col("product_id").isNotNull() &
    (F.col("quantity") > 0) &
    (F.col("unit_price") >= 0) &
    F.col("discount_pct").between(0, 1)
)

valid_orders = orders_typed.filter(valid_condition)
rejected_orders = orders_typed.filter(~valid_condition)

dedupe_window = Window.partitionBy("order_id", "order_line_id").orderBy(F.col("updated_at").desc_nulls_last())
orders_deduped = (
    valid_orders
    .withColumn("_rn", F.row_number().over(dedupe_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

for name, df in {
    "customers": customers_clean,
    "products": products_clean,
    "orders": orders_deduped,
    "rejected_orders": rejected_orders
}.items():
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .save(f"{silver_path}/{name}"))
