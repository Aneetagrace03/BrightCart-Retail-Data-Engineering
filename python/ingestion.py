
import csv
import json
import os
import sys
from pathlib import Path

import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv


# ============================================================
# BRIGHTCART - RETAIL DATA ENGINEERING
# STAGE 2: DATA INGESTION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent
SOURCE_DIR = BASE_DIR / "data" / "source"

# Load environment variables from project root
load_dotenv(BASE_DIR / ".env")


# ============================================================
# DATABASE CONFIGURATION
# ============================================================

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "database": os.getenv("DB_NAME", "retail_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "connect_timeout": 10
}

DB_SCHEMA = os.getenv("DB_SCHEMA", "staging")


# ============================================================
# TABLE CONFIGURATION
# ============================================================

TABLES = {
    "customers": [
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "phone",
        "city",
        "region",
        "segment",
        "registration_date"
    ],

    "products": [
        "product_id",
        "product_name",
        "category",
        "sub_category",
        "brand",
        "unit_price",
        "unit_cost"
    ],

    "stores": [
        "store_id",
        "store_name",
        "city",
        "region",
        "store_type",
        "opened_date"
    ],

    "orders": [
        "order_id",
        "customer_id",
        "store_id",
        "order_date",
        "channel",
        "payment_method"
    ],

    "sales_details": [
        "line_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "discount_pct"
    ]
}


# Parent tables first
LOAD_ORDER = [
    "customers",
    "products",
    "stores",
    "orders",
    "sales_details"
]

# Child tables first when replacing staging contents
DELETE_ORDER = [
    "sales_details",
    "orders",
    "customers",
    "products",
    "stores"
]


# ============================================================
# MANIFEST VALIDATION
# ============================================================

def load_manifest():

    manifest_path = SOURCE_DIR / "_manifest.json"

    if not manifest_path.exists():
        raise FileNotFoundError(
            f"Manifest not found: {manifest_path}"
        )

    with open(manifest_path, "r", encoding="utf-8") as file:
        manifest = json.load(file)

    # Support both manifest formats used in the project.
    expected_counts = manifest.get("row_counts")

    if expected_counts is None:
        expected_counts = manifest.get("source_row_counts")

    if expected_counts is None:
        raise ValueError(
            "Manifest must contain either "
            "'row_counts' or 'source_row_counts'."
        )

    # Validate all five table counts.
    for table in LOAD_ORDER:

        if table not in expected_counts:
            raise ValueError(
                f"{table} is missing from manifest."
            )

        expected_counts[table] = int(expected_counts[table])

    return manifest, expected_counts


# ============================================================
# CSV VALIDATION
# ============================================================

def validate_csv_files(expected_counts):

    print("\n" + "=" * 65)
    print("STEP 1: VALIDATING SOURCE CSV FILES")
    print("=" * 65)

    file_information = {}

    for table in LOAD_ORDER:

        csv_path = SOURCE_DIR / f"{table}.csv"

        if not csv_path.exists():
            raise FileNotFoundError(
                f"Missing CSV file: {csv_path}"
            )

        if csv_path.stat().st_size == 0:
            raise ValueError(
                f"{table}.csv is empty."
            )

        # Read and validate CSV header and count rows.
        with open(
            csv_path,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.reader(file)

            header = next(reader, None)

            if header != TABLES[table]:
                raise ValueError(
                    f"\nColumn mismatch in {table}.csv\n"
                    f"Expected: {TABLES[table]}\n"
                    f"Found: {header}"
                )

            actual_file_count = sum(
                1 for row in reader
            )

        expected = expected_counts[table]

        if actual_file_count != expected:
            raise ValueError(
                f"Manifest count mismatch for {table}.\n"
                f"Expected: {expected:,}\n"
                f"Actual: {actual_file_count:,}"
            )

        file_information[table] = {
            "path": csv_path,
            "rows": actual_file_count
        }

        print(
            f"PASS | {table:<15} "
            f"{actual_file_count:>12,} rows"
        )

    print("\nAll five source files passed validation.")

    return file_information


# ============================================================
# DATABASE CONNECTION
# ============================================================

def connect_database():

    if not DB_CONFIG["password"]:
        raise ValueError(
            "DB_PASSWORD is missing from your .env file."
        )

    print("\n" + "=" * 65)
    print("STEP 2: CONNECTING TO POSTGRESQL")
    print("=" * 65)

    conn = psycopg2.connect(**DB_CONFIG)

    print("PASS | PostgreSQL connection successful.")

    return conn


# ============================================================
# TEMPORARY TABLE CREATION
# ============================================================

def create_temporary_tables(cursor):

    print("\n" + "=" * 65)
    print("STEP 3: CREATING TEMPORARY STAGING TABLES")
    print("=" * 65)

    for table in LOAD_ORDER:

        temp_table = f"tmp_{table}"

        cursor.execute(
            sql.SQL("""
                CREATE TEMPORARY TABLE {}
                (LIKE {}.{} INCLUDING DEFAULTS)
                ON COMMIT DROP;
            """).format(
                sql.Identifier(temp_table),
                sql.Identifier(DB_SCHEMA),
                sql.Identifier(table)
            )
        )

        print(f"PASS | Temporary table created: {temp_table}")


# ============================================================
# POSTGRESQL COPY INGESTION
# ============================================================

def copy_data(cursor, file_information):

    print("\n" + "=" * 65)
    print("STEP 4: LOADING DATA USING POSTGRESQL COPY")
    print("=" * 65)

    loaded_counts = {}

    for table in LOAD_ORDER:

        csv_path = file_information[table]["path"]

        columns = TABLES[table]

        column_sql = sql.SQL(", ").join(
            sql.Identifier(column)
            for column in columns
        )

        copy_statement = sql.SQL("""
            COPY {} ({})
            FROM STDIN
            WITH (
                FORMAT CSV,
                HEADER TRUE,
                NULL ''
            );
        """).format(
            sql.Identifier(f"tmp_{table}"),
            column_sql
        )

        print(f"\nLoading {table}.csv ...")

        with open(
            csv_path,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            cursor.copy_expert(
                copy_statement.as_string(cursor),
                file
            )

        # Verify temporary table row count.
        cursor.execute(
            sql.SQL("SELECT COUNT(*) FROM {}").format(
                sql.Identifier(f"tmp_{table}")
            )
        )

        actual_count = cursor.fetchone()[0]

        expected_count = file_information[table]["rows"]

        if actual_count != expected_count:
            raise ValueError(
                f"Row count mismatch in {table}."
            )

        loaded_counts[table] = actual_count

        print(
            f"PASS | {table:<15} "
            f"{actual_count:>12,} rows"
        )

    return loaded_counts


# ============================================================
# REPLACE STAGING DATA SAFELY
# ============================================================

def replace_staging_data(cursor):

    print("\n" + "=" * 65)
    print("STEP 5: UPDATING STAGING TABLES")
    print("=" * 65)

    # Delete old rows in child-first order.
    # This happens inside the same transaction.
    for table in DELETE_ORDER:

        cursor.execute(
            sql.SQL("DELETE FROM {}.{}").format(
                sql.Identifier(DB_SCHEMA),
                sql.Identifier(table)
            )
        )

        print(f"PASS | Old staging data cleared: {table}")

    # Insert new records in parent-first order.
    for table in LOAD_ORDER:

        columns = sql.SQL(", ").join(
            sql.Identifier(column)
            for column in TABLES[table]
        )

        insert_statement = sql.SQL("""
            INSERT INTO {}.{} ({})
            SELECT {}
            FROM {};
        """).format(
            sql.Identifier(DB_SCHEMA),
            sql.Identifier(table),
            columns,
            columns,
            sql.Identifier(f"tmp_{table}")
        )

        cursor.execute(insert_statement)

        print(
            f"PASS | New staging data inserted: {table}"
        )


# ============================================================
# FINAL ROW COUNT VERIFICATION
# ============================================================

def verify_final_counts(cursor, expected_counts):

    print("\n" + "=" * 65)
    print("STEP 6: FINAL ROW COUNT VERIFICATION")
    print("=" * 65)

    all_correct = True

    results = {}

    for table in LOAD_ORDER:

        cursor.execute(
            sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                sql.Identifier(DB_SCHEMA),
                sql.Identifier(table)
            )
        )

        actual = cursor.fetchone()[0]

        expected = expected_counts[table]

        passed = actual == expected

        results[table] = {
            "expected": expected,
            "actual": actual,
            "status": "PASS" if passed else "FAIL"
        }

        print(
            f"{table:<15} "
            f"Expected: {expected:>12,} | "
            f"Actual: {actual:>12,} | "
            f"{'PASS' if passed else 'FAIL'}"
        )

        if not passed:
            all_correct = False

    if not all_correct:
        raise ValueError(
            "Final staging row count verification failed."
        )

    print("\nAll five staging tables passed verification.")

    return results


# ============================================================
# MAIN PIPELINE
# ============================================================

def main():

    print("\n" + "=" * 65)
    print("BRIGHTCART RETAIL DATA ENGINEERING")
    print("DATA INGESTION PIPELINE")
    print("=" * 65)

    conn = None
    cursor = None

    try:

        # 1. Load manifest
        manifest, expected_counts = load_manifest()

        print(
            f"\nDataset seed: {manifest.get('seed', 'Not specified')}"
        )

        # 2. Validate all CSV files before database changes
        file_information = validate_csv_files(
            expected_counts
        )

        # 3. Connect to PostgreSQL
        conn = connect_database()
        conn.autocommit = False

        cursor = conn.cursor()

        # 4. Check staging schema
        cursor.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name = %s;",
            (DB_SCHEMA,)
        )

        if cursor.fetchone() is None:
            raise ValueError(
                f"Schema '{DB_SCHEMA}' does not exist. "
                "Run database_creation.sql first."
            )

        # 5. Create temporary tables
        create_temporary_tables(cursor)

        # 6. Load all CSV files
        loaded_counts = copy_data(
            cursor,
            file_information
        )

        # 7. Replace staging data only after successful COPY
        replace_staging_data(cursor)

        # 8. Verify final staging counts
        results = verify_final_counts(
            cursor,
            expected_counts
        )

        # 9. Commit only after all validations pass
        conn.commit()

        print("\n" + "=" * 65)
        print("INGESTION COMPLETED SUCCESSFULLY!")
        print("=" * 65)

        print(f"Database: {DB_CONFIG['database']}")
        print(f"Schema: {DB_SCHEMA}")

        total_rows = sum(loaded_counts.values())

        print(f"Total rows loaded: {total_rows:,}")

        print("\nAll staging tables were loaded and verified.")

        return results

    except Exception as error:

        if conn is not None:
            conn.rollback()

        print("\n" + "=" * 65)
        print("INGESTION FAILED!")
        print("=" * 65)

        print(f"Error type: {type(error).__name__}")
        print(f"Error message: {error}")

        print(
            "\nDatabase transaction rolled back. "
            "Previously committed staging data is preserved."
        )

        raise

    finally:

        if cursor is not None:
            cursor.close()

        if conn is not None:
            conn.close()

        print("\nDatabase connection closed.")


# ============================================================
# PROGRAM ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:
        main()

    except Exception:
        sys.exit(1)
