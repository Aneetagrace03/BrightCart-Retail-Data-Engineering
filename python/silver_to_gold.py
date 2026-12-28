
"""
BRIGHTCART RETAIL DATA ENGINEERING
SILVER TO GOLD DATA WAREHOUSE

Features:
1. Reads Silver Parquet files.
2. Loads customer, product and store dimensions.
3. Implements Customer SCD Type 2.
4. Generates the Date dimension.
5. Calculates sales, discounts, costs and profits.
6. Loads the Sales Fact table.
7. Prevents duplicate sales using line_id.
8. Supports incremental execution.
"""

from pathlib import Path
from datetime import date, timedelta
from decimal import Decimal

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from db import get_connection


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[1]

SILVER = ROOT / "data" / "silver"

BATCH_SIZE = 5000


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def clean_value(value):

    """Convert Pandas and NumPy values into Python values."""

    if value is None:
        return None

    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    if hasattr(value, "item"):
        value = value.item()

    if isinstance(value, pd.Timestamp):
        return value.date()

    return value


def convert_date(value):

    if value is None or pd.isna(value):
        return None

    return pd.Timestamp(value).date()


def execute_batch(cur, sql, records):

    """Insert records in batches."""

    if not records:
        return

    for start in range(0, len(records), BATCH_SIZE):

        batch = records[start:start + BATCH_SIZE]

        execute_values(
            cur,
            sql,
            batch,
            page_size=BATCH_SIZE
        )


# ============================================================
# 3. READ SILVER PARQUET FILES
# ============================================================

def read_silver_files():

    print("\nReading Silver Parquet files...")

    files = {
        "customers": "customers.parquet",
        "orders": "orders.parquet",
        "products": "products.parquet",
        "stores": "stores.parquet",
        "sales": "sales_details.parquet"
    }

    data = {}

    for name, filename in files.items():

        path = SILVER / filename

        if not path.exists():
            raise FileNotFoundError(
                f"File not found: {path}"
            )

        data[name] = pd.read_parquet(path)

        print(
            f"{name}: {len(data[name]):,} rows"
        )

    return data


# ============================================================
# 4. CUSTOMER DIMENSION - SCD TYPE 2
# ============================================================

def load_customers(cur, customers):

    print("\nLoading Customer Dimension...")

    customers = customers.copy()

    customers["registration_date"] = pd.to_datetime(
        customers["registration_date"],
        errors="coerce"
    )

    if customers["registration_date"].isna().any():
        raise ValueError(
            "Invalid customer registration date found."
        )

    customers["phone"] = customers["phone"].astype("string")

    inserted = 0
    updated = 0

    for row in customers.itertuples(index=False):

        customer_id = int(row.customer_id)

        registration_date = convert_date(
            row.registration_date
        )

        new_values = (
            clean_value(row.first_name),
            clean_value(row.last_name),
            clean_value(row.email),
            clean_value(row.phone),
            clean_value(row.city),
            clean_value(row.region),
            clean_value(row.segment),
            registration_date
        )

        cur.execute(
            """
            SELECT
                customer_key,
                first_name,
                last_name,
                email,
                phone,
                city,
                region,
                segment,
                registration_date,
                effective_from
            FROM gold.dim_customer
            WHERE customer_id = %s
              AND is_current = TRUE
            """,
            (customer_id,)
        )

        existing = cur.fetchone()

        # First version of a customer.

        if existing is None:

            cur.execute(
                """
                INSERT INTO gold.dim_customer (
                    customer_id,
                    first_name,
                    last_name,
                    email,
                    phone,
                    city,
                    region,
                    segment,
                    registration_date,
                    effective_from,
                    effective_to,
                    is_current
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, NULL, TRUE
                )
                """,
                (
                    customer_id,
                    *new_values,
                    registration_date
                )
            )

            inserted += 1

        else:

            old_values = tuple(existing[1:9])

            if old_values != new_values:

                effective_date = date.today()

                # Avoid overlapping or zero-length versions.
                if effective_date <= existing[9]:
                    effective_date = (
                        existing[9] + timedelta(days=1)
                    )

                # Expire previous customer version.

                cur.execute(
                    """
                    UPDATE gold.dim_customer
                    SET
                        effective_to = %s,
                        is_current = FALSE
                    WHERE customer_key = %s
                    """,
                    (
                        effective_date,
                        existing[0]
                    )
                )

                # Insert new customer version.

                cur.execute(
                    """
                    INSERT INTO gold.dim_customer (
                        customer_id,
                        first_name,
                        last_name,
                        email,
                        phone,
                        city,
                        region,
                        segment,
                        registration_date,
                        effective_from,
                        effective_to,
                        is_current
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, NULL, TRUE
                    )
                    """,
                    (
                        customer_id,
                        *new_values,
                        effective_date
                    )
                )

                updated += 1

    print("New customers:", inserted)
    print("Updated customer versions:", updated)


# ============================================================
# 5. PRODUCT DIMENSION
# ============================================================

def load_products(cur, products):

    print("\nLoading Product Dimension...")

    records = []

    for row in products.itertuples(index=False):

        records.append((
            int(row.product_id),
            clean_value(row.product_name),
            clean_value(row.category),
            clean_value(row.sub_category),
            clean_value(row.brand),
            clean_value(row.unit_price),
            clean_value(row.unit_cost)
        ))

    sql = """
        INSERT INTO gold.dim_product (
            product_id,
            product_name,
            category,
            sub_category,
            brand,
            unit_price,
            unit_cost
        )
        VALUES %s

        ON CONFLICT (product_id)
        DO UPDATE SET
            product_name = EXCLUDED.product_name,
            category = EXCLUDED.category,
            sub_category = EXCLUDED.sub_category,
            brand = EXCLUDED.brand,
            unit_price = EXCLUDED.unit_price,
            unit_cost = EXCLUDED.unit_cost
    """

    execute_batch(cur, sql, records)

    print("Products processed:", len(records))


# ============================================================
# 6. STORE DIMENSION
# ============================================================

def load_stores(cur, stores):

    print("\nLoading Store Dimension...")

    records = []

    for row in stores.itertuples(index=False):

        records.append((
            int(row.store_id),
            clean_value(row.store_name),
            clean_value(row.city),
            clean_value(row.region),
            clean_value(row.store_type),
            convert_date(row.opened_date)
        ))

    sql = """
        INSERT INTO gold.dim_store (
            store_id,
            store_name,
            city,
            region,
            store_type,
            opened_date
        )
        VALUES %s

        ON CONFLICT (store_id)
        DO UPDATE SET
            store_name = EXCLUDED.store_name,
            city = EXCLUDED.city,
            region = EXCLUDED.region,
            store_type = EXCLUDED.store_type,
            opened_date = EXCLUDED.opened_date
    """

    execute_batch(cur, sql, records)

    print("Stores processed:", len(records))


# ============================================================
# 7. DATE DIMENSION
# ============================================================

def load_dates(cur, orders):

    print("\nLoading Date Dimension...")

    dates = pd.to_datetime(
        orders["order_date"],
        errors="coerce"
    ).dropna().dt.normalize()

    if dates.empty:
        raise ValueError("No valid order dates found.")

    all_dates = pd.date_range(
        start=dates.min(),
        end=dates.max(),
        freq="D"
    )

    records = []

    for timestamp in all_dates:

        records.append((
            int(timestamp.strftime("%Y%m%d")),
            timestamp.date(),
            timestamp.day,
            timestamp.day_name(),
            int(timestamp.isocalendar().week),
            timestamp.month,
            timestamp.strftime("%B"),
            timestamp.quarter,
            timestamp.year,
            timestamp.weekday() >= 5
        ))

    sql = """
        INSERT INTO gold.dim_date (
            date_key,
            "date",
            day_number,
            day_name,
            week_number,
            month_number,
            month_name,
            quarter_number,
            year_number,
            is_weekend
        )
        VALUES %s

        ON CONFLICT (date_key)
        DO NOTHING
    """

    execute_batch(cur, sql, records)

    print("Dates processed:", len(records))


# ============================================================
# 8. LOAD DIMENSION LOOKUP DATA
# ============================================================

def load_dimension_lookups(cur):

    print("\nPreparing dimension lookups...")

    cur.execute(
        """
        SELECT product_id, product_key, unit_cost
        FROM gold.dim_product
        """
    )

    products = {
        row[0]: (row[1], row[2])
        for row in cur.fetchall()
    }

    cur.execute(
        """
        SELECT store_id, store_key
        FROM gold.dim_store
        """
    )

    stores = {
        row[0]: row[1]
        for row in cur.fetchall()
    }

    cur.execute(
        """
        SELECT
            customer_id,
            customer_key,
            effective_from,
            effective_to
        FROM gold.dim_customer
        """
    )

    customers = {}

    for row in cur.fetchall():

        customer_id = row[0]

        customers.setdefault(
            customer_id, []
        ).append(
            (row[1], row[2], row[3])
        )

    return products, stores, customers


# ============================================================
# 9. FACT SALES
# ============================================================

def load_fact_sales(cur, orders, sales):

    print("\nPreparing Sales Fact Table...")

    # Validate sales line uniqueness in Silver.

    if sales["line_id"].duplicated().any():
        raise ValueError(
            "Duplicate line_id found in Silver sales."
        )

    # Merge sales with order information.

    merged = sales.merge(
        orders[
            [
                "order_id",
                "customer_id",
                "store_id",
                "order_date",
                "channel"
            ]
        ],
        on="order_id",
        how="inner",
        validate="many_to_one"
    )

    products, stores, customers = load_dimension_lookups(cur)

    records = []

    skipped_customer = 0
    skipped_product = 0
    skipped_store = 0
    skipped_date = 0

    # Process each sales line.

    for row in merged.itertuples(index=False):

        order_date = convert_date(row.order_date)

        if order_date is None:
            skipped_date += 1
            continue

        customer_id = int(row.customer_id)
        product_id = int(row.product_id)
        store_id = int(row.store_id)

        # Product lookup.

        product = products.get(product_id)

        if product is None:
            skipped_product += 1
            continue

        product_key, unit_cost = product

        # Store lookup.

        store_key = stores.get(store_id)

        if store_key is None:
            skipped_store += 1
            continue

        # Customer SCD2 lookup.

        customer_key = None

        for key, effective_from, effective_to in customers.get(
            customer_id, []
        ):

            if (
                order_date >= effective_from
                and (
                    effective_to is None
                    or order_date < effective_to
                )
            ):
                customer_key = key
                break

        if customer_key is None:
            skipped_customer += 1
            continue

        # Date key.

        date_key = int(
            pd.Timestamp(order_date).strftime("%Y%m%d")
        )

        quantity = int(row.quantity)

        unit_price = Decimal(
            str(row.unit_price)
        )

        discount_pct = Decimal(
            str(clean_value(row.discount_pct) or 0)
        )

        unit_cost = Decimal(str(unit_cost))

        # Official project calculations.

        gross_amount = (
            Decimal(quantity) * unit_price
        )

        discount_amount = (
            gross_amount * discount_pct / Decimal("100")
        ).quantize(Decimal("0.01"))

        total_amount = (
            gross_amount - discount_amount
        ).quantize(Decimal("0.01"))

        cost_amount = (
            Decimal(quantity) * unit_cost
        ).quantize(Decimal("0.01"))

        profit_amount = (
            total_amount - cost_amount
        ).quantize(Decimal("0.01"))

        records.append((
            int(customer_key),
            int(product_key),
            int(store_key),
            int(date_key),
            int(row.order_id),
            int(row.line_id),
            clean_value(row.channel),
            quantity,
            unit_price,
            discount_amount,
            total_amount,
            cost_amount,
            profit_amount
        ))

    # Insert only new fact rows.

    sql = """
        INSERT INTO gold.fact_sales (
            customer_key,
            product_key,
            store_key,
            date_key,
            order_id,
            line_id,
            channel,
            quantity,
            unit_price,
            discount_amount,
            total_amount,
            cost_amount,
            profit_amount
        )
        VALUES %s

        ON CONFLICT (line_id)
        DO NOTHING
    """

    execute_batch(cur, sql, records)

    print("Valid fact rows prepared:", len(records))
    print("Skipped - missing customer version:", skipped_customer)
    print("Skipped - missing product:", skipped_product)
    print("Skipped - missing store:", skipped_store)
    print("Skipped - invalid date:", skipped_date)


# ============================================================
# 10. VERIFY GOLD TABLES
# ============================================================

def verify_gold(cur):

    print("\n" + "=" * 60)
    print("GOLD LAYER ROW COUNTS")
    print("=" * 60)

    tables = [
        "dim_customer",
        "dim_product",
        "dim_store",
        "dim_date",
        "fact_sales"
    ]

    for table in tables:

        cur.execute(
            f"SELECT COUNT(*) FROM gold.{table}"
        )

        count = cur.fetchone()[0]

        print(f"{table}: {count:,} rows")

    # Check current customer versions.

    cur.execute(
        """
        SELECT COUNT(*)
        FROM gold.dim_customer
        WHERE is_current = TRUE
        """
    )

    print(
        "Current customers:",
        f"{cur.fetchone()[0]:,}"
    )

    # Check duplicate fact IDs.

    cur.execute(
        """
        SELECT COUNT(*)
        FROM (
            SELECT line_id
            FROM gold.fact_sales
            GROUP BY line_id
            HAVING COUNT(*) > 1
        ) duplicates
        """
    )

    print(
        "Duplicate fact line IDs:",
        cur.fetchone()[0]
    )


# ============================================================
# 11. MAIN FUNCTION
# ============================================================

def main():

    print("=" * 60)
    print("BRIGHTCART - SILVER TO GOLD LOADER")
    print("=" * 60)

    data = read_silver_files()

    conn = get_connection()

    try:

        with conn:

            with conn.cursor() as cur:

                load_customers(
                    cur,
                    data["customers"]
                )

                load_products(
                    cur,
                    data["products"]
                )

                load_stores(
                    cur,
                    data["stores"]
                )

                load_dates(
                    cur,
                    data["orders"]
                )

                load_fact_sales(
                    cur,
                    data["orders"],
                    data["sales"]
                )

                verify_gold(cur)

        print("\n" + "=" * 60)
        print("SILVER TO GOLD COMPLETED SUCCESSFULLY!")
        print("=" * 60)

    except Exception:

        print("\nGold loading failed. Transaction rolled back.")

        raise

    finally:

        conn.close()


# ============================================================
# 12. EXECUTION
# ============================================================

if __name__ == "__main__":
    main()
