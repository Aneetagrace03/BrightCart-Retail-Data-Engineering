# Retail Data Engineering Pipeline

An end-to-end synthetic retail data engineering project using Python, PostgreSQL and Power BI. It generates reproducible retail data, loads it into PostgreSQL, preserves raw data in Bronze, validates and cleans it into Silver, isolates rejected records in Quarantine, and builds a Gold star-schema warehouse for analytics.

## Technology stack
- Python 3.11/3.12, NumPy, Pandas, Faker
- PostgreSQL 16, SQL, psycopg2 `COPY`
- Power BI Desktop
- Git and GitHub

## Data scale
The default generator creates 50,000 unique customers plus deliberate duplicate customer rows, 1,000 products, 25 stores, 400,000 orders and exactly 1,000,000 sales line items. The generated `_manifest.json` records row counts and injected quality issues. Data is fictional and reproducible using seed 42.

## Architecture
`Python generator → source CSV → PostgreSQL staging → Bronze raw layer → Silver validated layer + Quarantine → Gold star schema → Power BI`

## Repository layout
```text
python/                 Data generation, ingestion, layer processing and loading
sql/                    Database DDL, basic/advanced SQL, quality checks, Gold warehouse
 data/source/           Generated CSV source files (not committed)
data/bronze/            Immutable raw copies (not committed)
data/silver/            Cleaned CSV files (not committed)
data/quarantine/        Rejected CSV files (not committed)
data/gold/              Optional exports
reports/                Reconciliation and performance reports
powerbi/                Dashboard build guide and PBIX output
```

## Setup (PowerShell)
1. Install Python 3.11 or 3.12 and PostgreSQL 16.
2. Open this repository folder in VS Code and create/activate a virtual environment:
   ```powershell
   py -3.12 -m venv venv
   .\venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   Copy-Item .env.example .env
   ```
3. Edit `.env` and set the local PostgreSQL password. Never commit `.env`.
4. In pgAdmin, create a database named `retail_db`. Open Query Tool on that database and execute `sql/database_creation.sql`.
5. Generate the data:
   ```powershell
   python python/generate_data.py
   ```
6. Load source CSVs into staging:
   ```powershell
   python python/ingestion.py
   ```
7. Preserve Bronze, clean Silver, quarantine rejects and create reconciliation reports:
   ```powershell
   python python/process_layers.py
   ```
8. Load Bronze, Silver and Quarantine into PostgreSQL:
   ```powershell
   python python/load_layers.py
   ```
9. In pgAdmin Query Tool, execute `sql/gold_warehouse.sql` to build the Gold star schema and reporting views.
10. Execute `sql/analysis.sql` and review `reports/reconciliation.csv` and `reports/layer_summary.json`.
11. Follow `powerbi/POWER_BI_GUIDE.md` to create and save the Power BI report.

## Data quality rules
- Duplicate customer IDs: keep the first record in Silver; duplicate rows are retained in Quarantine.
- Orders with invalid dates or unknown store IDs: quarantined.
- Sales with zero/negative quantity: quarantined.
- Duplicate sales business lines (same order, product, quantity, unit price and discount): keep first; duplicates quarantined. `line_id` is excluded from the duplicate signature.
- Reconciliation reports source, Silver, quarantine and removed duplicate counts for each table.

## Gold warehouse
The Gold schema contains `dim_customer`, `dim_product`, `dim_store`, `dim_date` and `fact_sales`, plus reporting views for monthly revenue, product performance, regional performance and customer performance.

## Performance
Use the two EXPLAIN ANALYZE tests in `sql/advanced_queries.sql`. Record actual before/after timings from your PostgreSQL instance in `reports/query_performance_report.md`. PostgreSQL may choose a sequential scan for small tables; index creation does not guarantee an index scan.

## Important
Generated CSVs and the local virtual environment are intentionally excluded from Git because they are large and reproducible. Keep the Python generator and manifest specification in Git. The Power BI `.pbix` file is created locally in Power BI Desktop and should be added after it is saved.
