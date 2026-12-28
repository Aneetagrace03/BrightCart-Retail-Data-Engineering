# Query Performance Report

Database: `retail_db` | DBMS: PostgreSQL 16

Record the values from your own pgAdmin `EXPLAIN ANALYZE` output. Do not use invented timings.

| Query | Before index (ms) | After index (ms) | Plan before | Plan after |
|---|---:|---:|---|---|
| `staging.orders WHERE customer_id = 100` | Pending measurement | Pending measurement | Pending | Pending |
| `staging.sales_details WHERE order_id = 100` | Pending measurement | Pending measurement | Pending | Pending |

Indexes: `idx_orders_customer_id(customer_id)` and `idx_sales_order_id(order_id)`.

## Interpretation
Compare planning time, execution time, rows returned and scan type. PostgreSQL may correctly prefer a sequential scan when a table is small or the filter is not selective. Index existence is verified separately in `pg_indexes`.
