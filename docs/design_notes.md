# Design notes

## Layering

- **Landing:** immutable source extracts copied by ADF into ADLS Gen2.
- **Bronze:** raw Delta representation with ingestion timestamp and source filename.
- **Silver:** typed, standardized and deduplicated datasets; invalid order lines are written to a reject dataset.
- **Gold:** curated sales fact and daily aggregate for analytics.
- **Snowflake analytics:** customer/product dimensions and sales fact for reporting.

## Data quality controls

| Check | Rule |
|---|---|
| Primary key | customer_id, product_id, and (order_id, order_line_id) are not null |
| Duplicate handling | Keep latest updated_at for each order line |
| Quantity | Must be greater than zero |
| Price | Must be zero or positive |
| Discount | Must be between 0 and 1 |
| Referential integrity | Every fact customer/product should resolve to a dimension |
| Reconciliation | Compare source and target counts and net sales totals |

## Production considerations not implemented

Add a run ID, incremental watermark with a lookback window, idempotent MERGE logic, schema-drift handling, delete capture, late-arriving dimension strategy, monitoring/alerts, CI/CD and access policies before production use.
