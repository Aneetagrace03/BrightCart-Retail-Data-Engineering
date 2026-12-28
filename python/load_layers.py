
"""
Load Bronze, Silver and Quarantine CSV files into PostgreSQL.
"""

from pathlib import Path
import os
import psycopg2
from dotenv import load_dotenv


# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / ".env", override=True)


COLS = {
    "customers": (
        "customer_id,first_name,last_name,email,phone,city,region,"
        "segment,registration_date"
    ),

    "products": (
        "product_id,product_name,category,sub_category,brand,"
        "unit_price,unit_cost"
    ),

    "stores": (
        "store_id,store_name,city,region,store_type,opened_date"
    ),

    "orders": (
        "order_id,customer_id,store_id,order_date,channel,payment_method"
    ),

    "sales_details": (
        "line_id,order_id,product_id,quantity,unit_price,discount_pct"
    ),
}


# --------------------------------------------------
# 2. COPY CSV INTO POSTGRESQL
# --------------------------------------------------

def copy_file(cur, table, columns, path):

    if not path.exists():
        raise FileNotFoundError(
            f"CSV file not found: {path}"
        )

    sql = (
        f"COPY {table} ({columns}) "
        "FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL '')"
    )

    with path.open("r", encoding="utf-8") as file:
        cur.copy_expert(sql, file)


# --------------------------------------------------
# 3. CREATE DATABASE TABLE
# --------------------------------------------------

def create_table(
    cur,
    schema,
    table,
    columns,
    raw=False,
    quarantine=False
):

    full_table = f"{schema}.{table}"

    # For rejected tables, remove the suffix to find
    # the corresponding original staging table.
    source_table = table.removesuffix("_rejected")

    # Drop old table if it exists.
    cur.execute(
        f"DROP TABLE IF EXISTS {full_table}"
    )

    # Create using the original staging table structure.
    cur.execute(
        f"CREATE TABLE {full_table} "
        f"(LIKE staging.{source_table} INCLUDING DEFAULTS)"
    )

    # Preserve raw values as TEXT in Bronze and Quarantine.
    if raw:

        for column in columns.split(","):

            column = column.strip()

            cur.execute(
                f"ALTER TABLE {full_table} "
                f"ALTER COLUMN {column} TYPE TEXT "
                f"USING {column}::TEXT"
            )

    # Add quarantine reason column.
    if quarantine:

        cur.execute(
            f"ALTER TABLE {full_table} "
            "ADD COLUMN quarantine_reason TEXT"
        )


# --------------------------------------------------
# 4. LOAD BRONZE LAYER
# --------------------------------------------------

def load_bronze(cur):

    print("\nLoading BRONZE layer...")

    cur.execute(
        "CREATE SCHEMA IF NOT EXISTS bronze"
    )

    for table, columns in COLS.items():

        create_table(
            cur=cur,
            schema="bronze",
            table=table,
            columns=columns,
            raw=True
        )

        path = (
            ROOT
            / "data"
            / "bronze"
            / f"{table}.csv"
        )

        copy_file(
            cur,
            f"bronze.{table}",
            columns,
            path
        )

        cur.execute(
            f"SELECT COUNT(*) FROM bronze.{table}"
        )

        count = cur.fetchone()[0]

        print(
            f"bronze.{table}: {count:,} rows"
        )


# --------------------------------------------------
# 5. LOAD SILVER LAYER
# --------------------------------------------------

def load_silver(cur):

    print("\nLoading SILVER layer...")

    cur.execute(
        "CREATE SCHEMA IF NOT EXISTS silver"
    )

    for table, columns in COLS.items():

        create_table(
            cur=cur,
            schema="silver",
            table=table,
            columns=columns,
            raw=False
        )

        path = (
            ROOT
            / "data"
            / "silver"
            / f"{table}.csv"
        )

        copy_file(
            cur,
            f"silver.{table}",
            columns,
            path
        )

        cur.execute(
            f"SELECT COUNT(*) FROM silver.{table}"
        )

        count = cur.fetchone()[0]

        print(
            f"silver.{table}: {count:,} rows"
        )


# --------------------------------------------------
# 6. LOAD QUARANTINE LAYER
# --------------------------------------------------

def load_quarantine(cur):

    print("\nLoading QUARANTINE layer...")

    cur.execute(
        "CREATE SCHEMA IF NOT EXISTS quarantine"
    )

    for table, columns in COLS.items():

        quarantine_table = f"{table}_rejected"

        # Create quarantine table using the original
        # staging table structure.
        create_table(
            cur=cur,
            schema="quarantine",
            table=quarantine_table,
            columns=columns,
            raw=True,
            quarantine=True
        )

        path = (
            ROOT
            / "data"
            / "quarantine"
            / f"{quarantine_table}.csv"
        )

        copy_file(
            cur,
            f"quarantine.{quarantine_table}",
            columns + ",quarantine_reason",
            path
        )

        cur.execute(
            f"SELECT COUNT(*) "
            f"FROM quarantine.{quarantine_table}"
        )

        count = cur.fetchone()[0]

        print(
            f"quarantine.{quarantine_table}: "
            f"{count:,} rows"
        )


# --------------------------------------------------
# 7. MAIN FUNCTION
# --------------------------------------------------

def main():

    print("=" * 55)
    print("RETAIL DATA ENGINEERING - DATABASE LAYER LOADER")
    print("=" * 55)

    try:

        conn = psycopg2.connect(
            host=os.getenv("PGHOST", "localhost"),
            port=os.getenv("PGPORT", "5432"),
            dbname=os.getenv("PGDATABASE", "retail_db"),
            user=os.getenv("PGUSER", "postgres"),
            password=os.getenv("PGPASSWORD"),
        )

        print("\nPostgreSQL connected successfully!")

        try:

            # One transaction for all three layers.
            # If a loading step fails, changes are rolled back.
            with conn:

                with conn.cursor() as cur:

                    load_bronze(cur)

                    load_silver(cur)

                    load_quarantine(cur)

            print("\n" + "=" * 55)
            print("SUCCESS!")
            print("Bronze layer loaded.")
            print("Silver layer loaded.")
            print("Quarantine layer loaded.")
            print("=" * 55)

        finally:

            conn.close()

    except Exception as error:

        print("\nERROR WHILE LOADING DATABASE LAYERS:")
        print(error)

        raise


# --------------------------------------------------
# 8. EXECUTION
# --------------------------------------------------

if __name__ == "__main__":
    main()
