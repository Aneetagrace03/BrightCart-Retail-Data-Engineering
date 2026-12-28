# BrightCart Data Quality Report

## Silver and Quarantine reconciliation

| Table | Source rows | Silver rows | Quarantine rows | Unaccounted | Reconciled |
|---|---:|---:|---:|---:|---|
| customers | 50500 | 50000 | 500 | 0 | True |
| products | 1000 | 995 | 5 | 0 | True |
| stores | 25 | 25 | 0 | 0 | True |
| orders | 400000 | 396208 | 3792 | 0 | True |
| sales_details | 1005000 | 986995 | 18005 | 0 | True |

**All tables reconciled:** True

Silver files are stored in Parquet format.
Rejected records are stored separately in Parquet format.
Each rejected record includes a quarantine_reason column.

Silver data was processed from the latest Bronze batch under
data/bronze/<batch_id>/.