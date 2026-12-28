
from pathlib import Path
import json

import pandas as pd


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[1]

BRONZE_ROOT = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
QUARANTINE = ROOT / "data" / "quarantine"

REPORTS = ROOT / "reports"
DOCS = ROOT / "docs"

TABLES = [
    "customers",
    "products",
    "stores",
    "orders",
    "sales_details"
]


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def normalize_id(series):
    """Convert valid whole-number IDs to nullable integers."""

    values = pd.to_numeric(series, errors="coerce")
    values = values.mask(values % 1 != 0)

    return values.astype("Int64")


def parse_order_dates(series):
    """Parse supported date formats."""

    raw = series.astype("string").str.strip()

    dates = pd.to_datetime(
        raw,
        format="%Y-%m-%d",
        errors="coerce"
    )

    missing = dates.isna()

    dates.loc[missing] = pd.to_datetime(
        raw.loc[missing],
        format="%m/%d/%Y",
        errors="coerce"
    )

    return dates


def empty_reasons(index):
    return pd.Series(
        "",
        index=index,
        dtype="string"
    )


def add_reason(reasons, mask, message):
    """Add a quarantine reason to matching records."""

    mask = mask.fillna(False)

    existing = reasons.loc[mask]

    reasons.loc[mask] = existing.apply(
        lambda value: (
            value + "; " if value else ""
        ) + message
    )

    return reasons


def separate_rows(df, bad_mask, reasons):
    """Separate clean records and rejected records."""

    bad_mask = bad_mask.fillna(False)

    clean = df.loc[~bad_mask].copy()
    rejected = df.loc[bad_mask].copy()

    if not rejected.empty:
        rejected["quarantine_reason"] = (
            reasons.loc[bad_mask].values
        )

    return clean, rejected


def require_columns(frames):

    required = {
        "customers": [
            "customer_id", "email", "city"
        ],
        "products": [
            "product_id", "unit_price", "unit_cost"
        ],
        "stores": [
            "store_id"
        ],
        "orders": [
            "order_id", "customer_id",
            "store_id", "order_date"
        ],
        "sales_details": [
            "line_id", "order_id", "product_id",
            "quantity", "unit_price", "discount_pct"
        ]
    }

    for table, columns in required.items():

        missing = [
            column
            for column in columns
            if column not in frames[table].columns
        ]

        if missing:
            raise ValueError(
                f"{table} is missing columns: {missing}"
            )


def save_parquet(df, path):

    df.to_parquet(
        path,
        index=False,
        engine="pyarrow"
    )


# ============================================================
# 3. LOAD DATA FROM THE LATEST BRONZE BATCH
# ============================================================

def load_source():
    """Load and validate the CSV files from the latest Bronze batch."""

    if not BRONZE_ROOT.exists():
        raise FileNotFoundError(
            f"Bronze directory not found: {BRONZE_ROOT}. "
            "Run bronze.py before Silver processing."
        )

    batches = [
        folder
        for folder in BRONZE_ROOT.iterdir()
        if folder.is_dir() and folder.name.startswith("batch_")
    ]

    if not batches:
        raise FileNotFoundError(
            "No Bronze batch found. Run bronze.py before Silver processing."
        )

    # Batch names contain sortable timestamps; use the newest batch name.
    latest_batch = max(batches, key=lambda folder: folder.name)

    print(f"\nReading Bronze batch: {latest_batch.name}")

    manifest_path = latest_batch / "_manifest.json"

    if not manifest_path.exists():
        raise FileNotFoundError(
            f"Manifest not found in Bronze batch: {manifest_path}"
        )

    with open(
        manifest_path,
        "r",
        encoding="utf-8"
    ) as file:
        manifest = json.load(file)

    frames = {}

    print("\nLOADING BRONZE DATA")

    for table in TABLES:

        path = latest_batch / f"{table}.csv"

        if not path.exists():
            raise FileNotFoundError(
                f"Missing Bronze file: {path}"
            )

        df = pd.read_csv(
            path,
            low_memory=False
        )

        if df.columns.duplicated().any():
            raise ValueError(
                f"Duplicate column names found in {table}"
            )

        frames[table] = df

        print(f"{table}: {len(df):,} rows")

        expected = manifest.get(
            "row_counts", {}
        ).get(table)

        if expected is None:
            expected = manifest.get(
                "source_row_counts", {}
            ).get(table)

        if expected is not None and len(df) != expected:
            raise ValueError(
                f"Manifest count mismatch for {table}: "
                f"expected {expected}, found {len(df)}"
            )

    require_columns(frames)

    return frames, manifest


# ============================================================
# 4. PROCESS CUSTOMERS
# ============================================================

def process_customers(df):

    df = df.copy()

    df["customer_id"] = normalize_id(
        df["customer_id"]
    )

    df["email"] = (
        df["email"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    df["city"] = (
        df["city"]
        .astype("string")
        .str.strip()
        .str.title()
    )

    duplicate_id = (
        df["customer_id"].duplicated(keep="first")
        & df["customer_id"].notna()
    )

    duplicate_email = (
        df["email"].duplicated(keep="first")
        & df["email"].notna()
        & df["email"].ne("")
    )

    missing_id = df["customer_id"].isna()

    missing_email = (
        df["email"].isna()
        | df["email"].eq("")
    )

    invalid_email = (
        df["email"].notna()
        & df["email"].ne("")
        & ~df["email"].str.contains(
            r"^[^@\s]+@[^@\s]+\.[^@\s]+$",
            regex=True,
            na=False
        )
    )

    reasons = empty_reasons(df.index)

    checks = [
        (duplicate_id, "duplicate_customer_id"),
        (duplicate_email, "duplicate_customer_email"),
        (missing_id, "missing_customer_id"),
        (missing_email, "missing_customer_email"),
        (invalid_email, "invalid_customer_email")
    ]

    for mask, message in checks:
        reasons = add_reason(reasons, mask, message)

    bad = (
        duplicate_id
        | duplicate_email
        | missing_id
        | missing_email
        | invalid_email
    )

    return separate_rows(df, bad, reasons)


# ============================================================
# 5. PROCESS PRODUCTS
# ============================================================

def process_products(df):

    df = df.copy()

    df["product_id"] = normalize_id(
        df["product_id"]
    )

    for column in ["unit_price", "unit_cost"]:

        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        ).astype("Float64")

    duplicate_id = (
        df["product_id"].duplicated(keep="first")
        & df["product_id"].notna()
    )

    missing_id = df["product_id"].isna()

    invalid_price = (
        df["unit_price"].isna()
        | df["unit_cost"].isna()
        | (df["unit_price"] <= 0)
        | (df["unit_cost"] <= 0)
        | (df["unit_price"] < df["unit_cost"])
    )

    reasons = empty_reasons(df.index)

    checks = [
        (duplicate_id, "duplicate_product_id"),
        (missing_id, "missing_or_invalid_product_id"),
        (invalid_price, "missing_or_invalid_product_price")
    ]

    for mask, message in checks:
        reasons = add_reason(reasons, mask, message)

    bad = duplicate_id | missing_id | invalid_price

    return separate_rows(df, bad, reasons)


# ============================================================
# 6. PROCESS STORES
# ============================================================

def process_stores(df):

    df = df.copy()

    df["store_id"] = normalize_id(
        df["store_id"]
    )

    duplicate_id = (
        df["store_id"].duplicated(keep="first")
        & df["store_id"].notna()
    )

    missing_id = df["store_id"].isna()

    reasons = empty_reasons(df.index)

    reasons = add_reason(
        reasons,
        duplicate_id,
        "duplicate_store_id"
    )

    reasons = add_reason(
        reasons,
        missing_id,
        "missing_or_invalid_store_id"
    )

    bad = duplicate_id | missing_id

    return separate_rows(df, bad, reasons)


# ============================================================
# 7. PROCESS ORDERS
# ============================================================

def process_orders(
    df,
    valid_customer_ids,
    valid_store_ids
):

    df = df.copy()

    for column in ["order_id", "customer_id", "store_id"]:

        df[column] = normalize_id(df[column])

    parsed_dates = parse_order_dates(
        df["order_date"]
    )

    missing_id = df["order_id"].isna()

    duplicate_id = (
        df["order_id"].duplicated(keep="first")
        & df["order_id"].notna()
    )

    missing_customer = df["customer_id"].isna()

    invalid_customer = (
        df["customer_id"].notna()
        & ~df["customer_id"].isin(valid_customer_ids)
    )

    missing_store = df["store_id"].isna()

    invalid_store = (
        df["store_id"].notna()
        & ~df["store_id"].isin(valid_store_ids)
    )

    invalid_date = parsed_dates.isna()

    reasons = empty_reasons(df.index)

    checks = [
        (missing_id, "missing_order_id"),
        (duplicate_id, "duplicate_order_id"),
        (missing_customer, "missing_customer_id"),
        (invalid_customer, "invalid_customer_reference"),
        (missing_store, "missing_store_id"),
        (invalid_store, "invalid_store_reference"),
        (invalid_date, "invalid_order_date")
    ]

    for mask, message in checks:
        reasons = add_reason(reasons, mask, message)

    bad = (
        missing_id
        | duplicate_id
        | missing_customer
        | invalid_customer
        | missing_store
        | invalid_store
        | invalid_date
    )

    clean, rejected = separate_rows(
        df,
        bad,
        reasons
    )

    # Keep the date as a proper datetime type in Parquet.
    clean["order_date"] = parsed_dates.loc[~bad]

    return clean, rejected


# ============================================================
# 8. PROCESS SALES DETAILS
# ============================================================

def process_sales(
    df,
    valid_order_ids,
    valid_product_ids
):

    df = df.copy()

    for column in ["line_id", "order_id", "product_id"]:

        df[column] = normalize_id(df[column])

    for column in ["quantity", "unit_price", "discount_pct"]:

        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        ).astype("Float64")

    missing_line = df["line_id"].isna()

    # Use line_id to identify duplicate sales records.
    # Do not deduplicate using the business-key combination,
    # because different legitimate sales lines can share it.

    duplicate_line = (
        df["line_id"].duplicated(keep="first")
        & df["line_id"].notna()
    )

    invalid_quantity = (
        df["quantity"].isna()
        | (df["quantity"] <= 0)
        | (df["quantity"] % 1 != 0)
    )

    invalid_price = (
        df["unit_price"].isna()
        | (df["unit_price"] <= 0)
    )

    invalid_discount = (
        df["discount_pct"].isna()
        | (df["discount_pct"] < 0)
        | (df["discount_pct"] > 100)
    )

    invalid_order = (
        df["order_id"].isna()
        | ~df["order_id"].isin(valid_order_ids)
    )

    invalid_product = (
        df["product_id"].isna()
        | ~df["product_id"].isin(valid_product_ids)
    )

    reasons = empty_reasons(df.index)

    checks = [
        (missing_line, "missing_line_id"),
        (duplicate_line, "duplicate_line_id"),
        (invalid_quantity, "invalid_quantity"),
        (invalid_price, "invalid_sales_price"),
        (invalid_discount, "invalid_discount"),
        (invalid_order, "invalid_order_reference"),
        (invalid_product, "invalid_product_reference")
    ]

    for mask, message in checks:
        reasons = add_reason(reasons, mask, message)

    bad = (
        missing_line
        | duplicate_line
        | invalid_quantity
        | invalid_price
        | invalid_discount
        | invalid_order
        | invalid_product
    )

    clean, rejected = separate_rows(
        df,
        bad,
        reasons
    )

    clean["quantity"] = clean["quantity"].astype("Int64")

    return clean, rejected


# ============================================================
# 9. MAIN PIPELINE
# ============================================================

def main():

    print("\n" + "=" * 65)
    print("BRIGHTCART - BRONZE TO SILVER PROCESSING")
    print("=" * 65)

    SILVER.mkdir(parents=True, exist_ok=True)
    QUARANTINE.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)
    DOCS.mkdir(parents=True, exist_ok=True)

    # Read the immutable raw CSV files from the latest Bronze batch.
    # Silver processing does not modify Bronze data.

    frames, manifest = load_source()

    cleaned = {}
    rejected = {}

    # --------------------------------------------------------
    # CUSTOMERS
    # --------------------------------------------------------

    print("\nPROCESSING CUSTOMERS")

    cleaned["customers"], rejected["customers"] = (
        process_customers(frames["customers"])
    )

    print(
        f"Clean: {len(cleaned['customers']):,} | "
        f"Rejected: {len(rejected['customers']):,}"
    )

    # --------------------------------------------------------
    # PRODUCTS
    # --------------------------------------------------------

    print("\nPROCESSING PRODUCTS")

    cleaned["products"], rejected["products"] = (
        process_products(frames["products"])
    )

    print(
        f"Clean: {len(cleaned['products']):,} | "
        f"Rejected: {len(rejected['products']):,}"
    )

    # --------------------------------------------------------
    # STORES
    # --------------------------------------------------------

    print("\nPROCESSING STORES")

    cleaned["stores"], rejected["stores"] = (
        process_stores(frames["stores"])
    )

    print(
        f"Clean: {len(cleaned['stores']):,} | "
        f"Rejected: {len(rejected['stores']):,}"
    )

    # Valid dimension IDs
    valid_customer_ids = set(
        cleaned["customers"]["customer_id"]
        .dropna()
        .astype(int)
    )

    valid_product_ids = set(
        cleaned["products"]["product_id"]
        .dropna()
        .astype(int)
    )

    valid_store_ids = set(
        cleaned["stores"]["store_id"]
        .dropna()
        .astype(int)
    )

    # --------------------------------------------------------
    # ORDERS
    # --------------------------------------------------------

    print("\nPROCESSING ORDERS")

    cleaned["orders"], rejected["orders"] = process_orders(
        frames["orders"],
        valid_customer_ids,
        valid_store_ids
    )

    print(
        f"Clean: {len(cleaned['orders']):,} | "
        f"Rejected: {len(rejected['orders']):,}"
    )

    valid_order_ids = set(
        cleaned["orders"]["order_id"]
        .dropna()
        .astype(int)
    )

    # --------------------------------------------------------
    # SALES DETAILS
    # --------------------------------------------------------

    print("\nPROCESSING SALES DETAILS")

    cleaned["sales_details"], rejected["sales_details"] = (
        process_sales(
            frames["sales_details"],
            valid_order_ids,
            valid_product_ids
        )
    )

    print(
        f"Clean: {len(cleaned['sales_details']):,} | "
        f"Rejected: {len(rejected['sales_details']):,}"
    )

    # ========================================================
    # 10. SAVE SILVER AND QUARANTINE PARQUET FILES
    # ========================================================

    print("\nSAVING PARQUET FILES")

    reconciliation = []

    for table in TABLES:

        silver_path = SILVER / f"{table}.parquet"

        quarantine_path = (
            QUARANTINE / f"{table}_rejected.parquet"
        )

        save_parquet(
            cleaned[table],
            silver_path
        )

        if rejected[table].empty:

            rejected[table] = pd.DataFrame(
                columns=list(frames[table].columns)
                + ["quarantine_reason"]
            )

        save_parquet(
            rejected[table],
            quarantine_path
        )

        source_count = len(frames[table])
        silver_count = len(cleaned[table])
        quarantine_count = len(rejected[table])

        unaccounted = (
            source_count
            - silver_count
            - quarantine_count
        )

        reconciliation.append({
            "table_name": table,
            "source_rows": source_count,
            "silver_rows": silver_count,
            "quarantine_rows": quarantine_count,
            "unaccounted_rows": unaccounted,
            "reconciled": unaccounted == 0
        })

        print(
            f"{table}: Silver={silver_count:,}, "
            f"Quarantine={quarantine_count:,}"
        )

    # ========================================================
    # 11. RECONCILIATION REPORT
    # ========================================================

    report = pd.DataFrame(reconciliation)

    report.to_csv(
        REPORTS / "reconciliation.csv",
        index=False
    )

    all_reconciled = bool(
        report["reconciled"].all()
    )

    summary = {
        "source_row_counts": {
            table: len(frames[table])
            for table in TABLES
        },
        "silver_row_counts": {
            table: len(cleaned[table])
            for table in TABLES
        },
        "quarantine_row_counts": {
            table: len(rejected[table])
            for table in TABLES
        },
        "all_reconciled": all_reconciled
    }

    with open(
        REPORTS / "layer_summary.json",
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            summary,
            file,
            indent=4
        )

    # ========================================================
    # 12. DATA QUALITY REPORT
    # ========================================================

    report_lines = [
        "# BrightCart Data Quality Report",
        "",
        "## Silver and Quarantine reconciliation",
        "",
        "| Table | Source rows | Silver rows | Quarantine rows | Unaccounted | Reconciled |",
        "|---|---:|---:|---:|---:|---|"
    ]

    for row in reconciliation:

        report_lines.append(
            f"| {row['table_name']} "
            f"| {row['source_rows']} "
            f"| {row['silver_rows']} "
            f"| {row['quarantine_rows']} "
            f"| {row['unaccounted_rows']} "
            f"| {row['reconciled']} |"
        )

    report_lines.extend([
        "",
        f"**All tables reconciled:** {all_reconciled}",
        "",
        "Silver files are stored in Parquet format.",
        "Rejected records are stored separately in Parquet format.",
        "Each rejected record includes a quarantine_reason column.",
        "",
        "Silver data was processed from the latest Bronze batch under",
        "data/bronze/<batch_id>/."
    ])

    with open(
        DOCS / "data_quality_report.md",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("\n".join(report_lines))

    # ========================================================
    # 13. FINAL VALIDATION
    # ========================================================

    print("\n" + "=" * 65)
    print("RECONCILIATION REPORT")
    print("=" * 65)

    print(report.to_string(index=False))

    print("\nAll tables reconciled:", all_reconciled)

    if not all_reconciled:

        raise RuntimeError(
            "Reconciliation failed. "
            "Check reports/reconciliation.csv"
        )

    print("\n" + "=" * 65)
    print("SILVER PROCESSING COMPLETED SUCCESSFULLY")
    print("=" * 65)

    print("Silver Parquet files: Created")
    print("Quarantine Parquet files: Created")
    print("Reconciliation report: Created")
    print("Data quality report: Created")


# ============================================================
# 14. EXECUTION
# ============================================================

if __name__ == "__main__":
    main()
