
from pathlib import Path
import json
import os
import sys

import psycopg2
from dotenv import load_dotenv


# --------------------------------------------------
# 1. PROJECT PATH AND ENVIRONMENT
# --------------------------------------------------

ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / ".env", override=True)

MANIFEST_PATH = ROOT / "data" / "source" / "_manifest.json"


# --------------------------------------------------
# 2. DATABASE CONNECTION
# --------------------------------------------------

def get_connection():

    password = os.getenv("PGPASSWORD")

    if not password:
        raise RuntimeError(
            f"PGPASSWORD not found. Check your .env file: {ROOT / '.env'}"
        )

    return psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=os.getenv("PGPORT", "5432"),
        dbname=os.getenv("PGDATABASE", "retail_db"),
        user=os.getenv("PGUSER", "postgres"),
        password=password
    )


# --------------------------------------------------
# 3. LOAD MANIFEST
# --------------------------------------------------

def load_manifest():

    if not MANIFEST_PATH.exists():
        raise FileNotFoundError(
            f"Manifest file not found: {MANIFEST_PATH}"
        )

    with open(MANIFEST_PATH, "r", encoding="utf-8") as file:
        manifest = json.load(file)

    if "row_counts" not in manifest:
        raise KeyError("Manifest is missing row_counts.")

    return manifest


# --------------------------------------------------
# 4. CHECK SOURCE CSV FILES
# --------------------------------------------------

def check_source_files(manifest):

    print("\n========== SOURCE FILE CHECK ==========")

    source_folder = ROOT / "data" / "source"

    all_present = True

    for table in manifest["row_counts"]:

        file_path = source_folder / f"{table}.csv"

        if file_path.exists():
            print(f"OK: {file_path.name} found")
        else:
            print(f"FAIL: {file_path.name} missing")
            all_present = False

    return all_present


# --------------------------------------------------
# 5. CHECK DATABASE ROW COUNTS
# --------------------------------------------------

def check_database_counts(conn, manifest):

    print("\n========== DATABASE ROW COUNT CHECK ==========")

    cursor = conn.cursor()

    all_correct = True

    for table, expected in manifest["row_counts"].items():

        # Check raw source records in BRONZE
        query = f'SELECT COUNT(*) FROM bronze."{table}"'

        try:

            cursor.execute(query)

            actual = cursor.fetchone()[0]

            print(
                f"bronze.{table}: "
                f"Expected = {expected:,}, Actual = {actual:,}"
            )

            if actual == expected:
                print("  PASS")
            else:
                print("  FAIL: Row count mismatch")
                all_correct = False

        except psycopg2.Error as error:

            print(f"ERROR checking {table}: {error}")

            conn.rollback()
            all_correct = False

    cursor.close()

    return all_correct


# --------------------------------------------------
# 6. DATA QUALITY CHECKS
# --------------------------------------------------

def check_data_quality(conn):

    print("\n========== DATA QUALITY CHECKS ==========")

    cursor = conn.cursor()

    # All quality checks are performed on CLEAN SILVER data.

    checks = {

        "Duplicate customer IDs": """
            SELECT COUNT(*)
            FROM (
                SELECT customer_id
                FROM silver.customers
                GROUP BY customer_id
                HAVING COUNT(*) > 1
            ) AS duplicates;
        """,

        "Duplicate customer emails (normalized)": """
            SELECT COUNT(*)
            FROM (
                SELECT LOWER(TRIM(email))
                FROM silver.customers
                WHERE email IS NOT NULL
                GROUP BY LOWER(TRIM(email))
                HAVING COUNT(*) > 1
            ) AS duplicates;
        """,

        "Messy city names": """
            SELECT COUNT(*)
            FROM silver.customers
            WHERE city IS NOT NULL
              AND (
                    city <> TRIM(city)
                    OR city <> INITCAP(TRIM(city))
                  );
        """,

        "Missing customer IDs in orders": """
            SELECT COUNT(*)
            FROM silver.orders
            WHERE customer_id IS NULL;
        """,

        "Invalid store references": """
            SELECT COUNT(*)
            FROM silver.orders o
            LEFT JOIN silver.stores s
                ON o.store_id = s.store_id
            WHERE o.store_id IS NULL
               OR s.store_id IS NULL;
        """,

        "Non-positive quantities": """
            SELECT COUNT(*)
            FROM silver.sales_details
            WHERE quantity <= 0;
        """,

        "Missing or invalid product prices": """
            SELECT COUNT(*)
            FROM silver.products
            WHERE unit_price IS NULL
               OR unit_cost IS NULL
               OR unit_price <= 0
               OR unit_cost <= 0
               OR unit_price < unit_cost;
        """,

        "Duplicate sales line records": """
            SELECT COALESCE(SUM(record_count - 1), 0)
            FROM (
                SELECT COUNT(*) AS record_count
                FROM silver.sales_details
                GROUP BY line_id, order_id, product_id,
                         quantity, unit_price, discount_pct
                HAVING COUNT(*) > 1
            ) AS duplicates;
        """
    }

    results = {}

    for name, query in checks.items():

        try:

            cursor.execute(query)

            count = cursor.fetchone()[0]

            results[name] = count

            print(f"{name}: {count:,}")

        except psycopg2.Error as error:

            print(f"ERROR in {name}: {error}")

            conn.rollback()

            results[name] = None

    cursor.close()

    return results


# --------------------------------------------------
# 7. CHECK BRONZE + SILVER + QUARANTINE TOTALS
# --------------------------------------------------

def check_layer_reconciliation(conn):

    print("\n========== LAYER RECONCILIATION ==========")

    cursor = conn.cursor()

    tables = [
        "customers",
        "products",
        "stores",
        "orders",
        "sales_details"
    ]

    all_correct = True

    for table in tables:

        try:

            cursor.execute(
                f'SELECT COUNT(*) FROM bronze."{table}"'
            )
            bronze_count = cursor.fetchone()[0]

            cursor.execute(
                f'SELECT COUNT(*) FROM silver."{table}"'
            )
            silver_count = cursor.fetchone()[0]

            cursor.execute(
                f'SELECT COUNT(*) FROM quarantine."{table}_rejected"'
            )
            quarantine_count = cursor.fetchone()[0]

            total = silver_count + quarantine_count

            print(f"\n{table}:")

            print(f"  Bronze:     {bronze_count:,}")
            print(f"  Silver:     {silver_count:,}")
            print(f"  Quarantine: {quarantine_count:,}")
            print(f"  Total:      {total:,}")

            if bronze_count == total:

                print("  PASS: Records reconciled")

            else:

                print("  FAIL: Record count mismatch")
                all_correct = False

        except psycopg2.Error as error:

            print(f"ERROR: {error}")

            conn.rollback()
            all_correct = False

    cursor.close()

    return all_correct


# --------------------------------------------------
# 8. MAIN FUNCTION
# --------------------------------------------------

def main():

    print("\n======================================")
    print(" RETAIL DATA PIPELINE VALIDATION")
    print("======================================")

    try:

        # Load manifest
        manifest = load_manifest()

        print("\nManifest loaded successfully.")

        # Check CSV files
        files_ok = check_source_files(manifest)

        # Connect to PostgreSQL
        print("\n========== DATABASE CONNECTION ==========")

        conn = get_connection()

        print("PostgreSQL connected successfully!")

        # Check Bronze counts
        counts_ok = check_database_counts(conn, manifest)

        # Check data quality
        quality_results = check_data_quality(conn)

        quality_ok = all(
            value is not None and value == 0
            for value in quality_results.values()
        )

        # Check layer reconciliation
        reconciliation_ok = check_layer_reconciliation(conn)

        conn.close()

        # Final summary
        print("\n======================================")
        print(" FINAL VALIDATION SUMMARY")
        print("======================================")

        print(
            "Source CSV files:",
            "PASS" if files_ok else "FAIL"
        )

        print(
            "Bronze row counts:",
            "PASS" if counts_ok else "FAIL"
        )

        print(
            "Silver data quality:",
            "PASS" if quality_ok else "FAIL"
        )

        print(
            "Layer reconciliation:",
            "PASS" if reconciliation_ok else "FAIL"
        )

        if (
            files_ok
            and counts_ok
            and quality_ok
            and reconciliation_ok
        ):

            print("\nVALIDATION COMPLETED SUCCESSFULLY!")

        else:

            print("\nVALIDATION COMPLETED WITH ISSUES.")
            sys.exit(1)

    except Exception as error:

        print("\nVALIDATION ERROR:")
        print(error)

        sys.exit(1)


# --------------------------------------------------
# 9. RUN PROGRAM
# --------------------------------------------------

if __name__ == "__main__":
    main()
