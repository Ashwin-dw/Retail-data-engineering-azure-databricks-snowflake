# Databricks

This folder contains Azure Databricks notebooks and PySpark scripts used in the Retail Data Engineering project.

### File Contents

- **Bronze Ingestion:** Ingests raw customer, order, and product data into the Bronze layer.
- **Silver Transformation:** Performs data cleansing, validation, and transformation to create structured and reliable datasets in the Silver layer.
- **Gold Sales Mart:** Creates business-ready sales datasets and aggregated metrics in the Gold layer for analytical reporting.

### Architecture
- Bronze – Raw data ingestion
- Silver – Cleaned and transformed data
- Gold – Business-level aggregated data

### Technologies
- Azure Databricks
- PySpark
- Delta Lake
- Azure Data Lake Storage

These notebooks demonstrate the Medallion Architecture for retail data processing.
