# Databricks notebook source
# Purpose: build a curated sales fact and daily product/region aggregate.

from pyspark.sql import functions as F

silver_path = "abfss://silver@<storage-account>.dfs.core.windows.net/retail"
gold_path = "abfss://gold@<storage-account>.dfs.core.windows.net/retail"

customers = spark.read.format("delta").load(f"{silver_path}/customers")
products = spark.read.format("delta").load(f"{silver_path}/products")
orders = spark.read.format("delta").load(f"{silver_path}/orders")

fact_sales = (
    orders.alias("o")
    .join(customers.alias("c"), "customer_id", "left")
    .join(products.alias("p"), "product_id", "left")
    .withColumn(
        "gross_sales",
        (F.col("o.quantity") * F.col("o.unit_price")).cast("decimal(14,2)")
    )
    .withColumn(
        "net_sales",
        (F.col("o.quantity") * F.col("o.unit_price") * (1 - F.col("o.discount_pct"))).cast("decimal(14,2)")
    )
    .select(
        "o.order_id", "o.order_line_id", "o.order_date", "o.customer_id",
        "c.region", "o.product_id", "p.category", "o.quantity",
        "o.unit_price", "o.discount_pct", "gross_sales", "net_sales",
        "o.order_status", "o.updated_at"
    )
)

daily_sales = (
    fact_sales
    .filter(F.upper(F.col("order_status")) != "CANCELLED")
    .groupBy("order_date", "region", "category")
    .agg(
        F.sum("net_sales").alias("net_revenue"),
        F.sum("quantity").alias("units_sold"),
        F.countDistinct("order_id").alias("order_count")
    )
)

(fact_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .save(f"{gold_path}/fact_sales"))
(daily_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .save(f"{gold_path}/daily_sales"))
