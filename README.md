# Retail Data Engineering — Azure Data Factory, ADLS Gen2, Databricks, PySpark + Snowflake

A self-contained portfolio project using **synthetic retail orders, customers and products**. It demonstrates a common Azure-to-Snowflake ELT pattern: Azure Data Factory-style orchestration, ADLS Gen2 landing/curated zones, PySpark transformations in Databricks, and Snowflake analytics tables.

> **Portfolio disclosure:** This is a self-created reference project using synthetic data. It is not connected to a real retailer, employer, Azure subscription, Databricks workspace or Snowflake account. The pipeline code and configuration are illustrative and have not been executed against live cloud services. Never commit real customer data, credentials, keys or connection strings.

## Architecture

1. Synthetic CSV files represent source-system extracts.
2. Azure Data Factory pipeline definitions describe copying files into ADLS Gen2 landing storage.
3. Databricks PySpark notebooks validate, clean and transform data into curated Delta-style outputs.
4. Snowflake SQL creates staging and dimensional analytics tables.
5. SQL validation queries check row counts, duplicates, nulls and revenue totals.

## Repository structure

```text
retail-data-engineering/
├── data/
│   ├── customers.csv
│   ├── products.csv
│   └── orders.csv
├── adf/
│   ├── pipeline_retail_ingestion.json
│   └── linked_service_templates.json
├── databricks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformations.py
│   └── 03_gold_sales_mart.py
├── snowflake/
│   ├── 01_create_objects.sql
│   ├── 02_load_and_model.sql
│   └── 03_data_quality_checks.sql
├── docs/
│   └── design_notes.md
└── README.md
```

## Data model

| Dataset | Grain | Key fields |
|---|---|---|
| Customers | One row per customer | customer_id |
| Products | One row per product | product_id |
| Orders | One row per order line | order_id, order_line_id |

The sample order data includes multiple lines per order. Revenue is calculated as `quantity * unit_price * (1 - discount_pct)`.

## Transformation rules

- Trim text fields and standardize customer/product attributes.
- Cast dates, quantities, prices and discounts to appropriate types.
- Reject rows with missing business keys or invalid quantities/prices.
- Remove duplicate order-line records using the latest `updated_at`.
- Enrich order lines with customer and product attributes.
- Calculate net sales and aggregate sales by order date, product and region.
- Keep rejected records separate for investigation instead of silently dropping them.

## Azure Data Factory

`adf/pipeline_retail_ingestion.json` is a template representation of a pipeline with parameterized source/landing paths and copy activities. Replace placeholders with your own linked services, datasets, integration runtime and storage paths before deploying. The linked-service template deliberately contains no secrets.

## Databricks / PySpark

The notebooks are provided as Python source files for readability and GitHub review. They use parameter placeholders for storage paths. In a real Databricks workspace, configure secrets and mount/access ADLS securely using managed identity or a supported credential passthrough approach. Do not hardcode account keys.

## Snowflake

The SQL scripts create a database/schema and example tables, then provide `COPY INTO` templates and transformation statements. Update the stage and file format names for your environment. No Snowflake connection is configured in this portfolio repository.

## Running status

This repository is intended for **code review and portfolio demonstration only**. It has not been deployed or run against live Azure, Databricks or Snowflake services. Cloud deployment requires environment-specific resources, permissions, linked services, stages and secrets.

## Interview explanation

"I created a retail data engineering portfolio pipeline that models ingestion from source CSV extracts into ADLS Gen2 using Azure Data Factory. I used PySpark transformations in Databricks to validate and clean customer, product and order data, create curated sales outputs, and prepare them for Snowflake analytics. I also included SQL-based data quality checks for duplicates, null keys, referential integrity and revenue reconciliation. The repository uses synthetic data and contains deployment templates rather than live company infrastructure."
