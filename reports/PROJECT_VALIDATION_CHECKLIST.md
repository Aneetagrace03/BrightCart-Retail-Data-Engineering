# Project Validation Checklist

- [ ] PostgreSQL database `retail_db` exists.
- [ ] Execute `sql/database_creation.sql` in `retail_db`.
- [ ] Run `python python/generate_data.py`; verify five source CSVs and `_manifest.json`.
- [ ] Run `python python/ingestion.py`; all staging row counts must match manifest.
- [ ] Run `python python/validate_pipeline.py`; all injected issue counts must match manifest.
- [ ] Run `python python/process_layers.py`; `reports/reconciliation.csv` must show `reconciled=True` for every table.
- [ ] Run `python python/load_layers.py`; verify Bronze, Silver and Quarantine tables in PostgreSQL.
- [ ] Execute `sql/gold_warehouse.sql`; verify Gold dimension and fact row counts.
- [ ] Execute `sql/analysis.sql` and review results.
- [ ] Create and save `powerbi/Retail_Sales_Dashboard.pbix` using `powerbi/POWER_BI_GUIDE.md`.
- [ ] Fill actual before/after EXPLAIN ANALYZE values in `reports/query_performance_report.md`.
- [ ] Add screenshots to `reports/screenshots/` and update README.
- [ ] Check `.env` is not tracked; push the project to GitHub.
