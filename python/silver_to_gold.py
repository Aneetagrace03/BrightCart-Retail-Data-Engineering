
"""
BRIGHTCART - SILVER TO GOLD DATA WAREHOUSE

Loads cleaned Silver Parquet data into PostgreSQL Gold.

Gold tables:
    dim_customer
    dim_product
    dim_store
    dim_date
    fact_sales

Features:
    - Customer SCD Type 2
    - Repair of identical duplicate customer versions
    - PostgreSQL-based customer comparison
    - Product and store upserts
    - Date dimension generation
    - Sales calculations
    - Duplicate fact protection
    - Referential integrity validation
    - Transaction-safe loading
"""

from pathlib import Path
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

import pandas as pd
from psycopg2.extras import execute_values

from db import get_connection


# ============================================================
# 1. CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[1]
SILVER = ROOT / "data" / "silver"

BATCH_SIZE = 5000
CENT = Decimal("0.01")


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def clean_value(value):
    """Convert pandas and NumPy values into Python values."""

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
    """Convert a value into datetime.date."""

    value = clean_value(value)

    if value is None:
        return None

    return pd.Timestamp(value).date()


def to_decimal(value, field_name):
    """Safely convert a value into Decimal."""

    value = clean_value(value)

    if value is None:
        raise ValueError(f"{field_name} is missing.")

    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(
            f"Invalid value in {field_name}: {value}"
        )


def money(value):
    """Round monetary values to two decimal places."""

    return value.quantize(
        CENT,
        rounding=ROUND_HALF_UP
    )


def execute_batch(cur, sql, records):
    """Execute records in batches."""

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


def require_columns(df, columns, filename):
    """Validate required Parquet columns."""

    missing = [
        column
        for column in columns
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"{filename} is missing columns: {missing}"
        )


# ============================================================
# 3. READ SILVER FILES
# ============================================================

def read_silver_files():

    print("\n" + "=" * 60)
    print("READING SILVER PARQUET FILES")
    print("=" * 60)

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
                f"Silver file not found: {path}"
            )

        df = pd.read_parquet(path)

        if df.empty:
            raise ValueError(
                f"Silver file is empty: {filename}"
            )

        data[name] = df

        print(f"{filename}: {len(df):,} rows")

    require_columns(
        data["customers"],
        [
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
        "customers.parquet"
    )

    require_columns(
        data["products"],
        [
            "product_id",
            "product_name",
            "category",
            "sub_category",
            "brand",
            "unit_price",
            "unit_cost"
        ],
        "products.parquet"
    )

    require_columns(
        data["stores"],
        [
            "store_id",
            "store_name",
            "city",
            "region",
            "store_type",
            "opened_date"
        ],
        "stores.parquet"
    )

    require_columns(
        data["orders"],
        [
            "order_id",
            "customer_id",
            "store_id",
            "order_date",
            "channel"
        ],
        "orders.parquet"
    )

    require_columns(
        data["sales"],
        [
            "line_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_pct"
        ],
        "sales_details.parquet"
    )

    return data


# ============================================================
# 4. REPAIR IDENTICAL CUSTOMER VERSIONS
# ============================================================

def repair_identical_customer_versions(cur):

    """
    Repair adjacent expired/current customer versions
    when all customer attributes are identical.

    Fact references are transferred to the original
    customer key before the redundant version is deleted.
    """

    print(
        "\nChecking for identical duplicate customer versions..."
    )

    cur.execute(
        """
        SELECT
            old.customer_key,
            current.customer_key,
            old.customer_id
        FROM gold.dim_customer old
        JOIN gold.dim_customer current
            ON old.customer_id = current.customer_id
        WHERE old.is_current = FALSE
          AND current.is_current = TRUE
          AND old.effective_to = current.effective_from

          AND old.first_name
              IS NOT DISTINCT FROM current.first_name

          AND old.last_name
              IS NOT DISTINCT FROM current.last_name

          AND old.email
              IS NOT DISTINCT FROM current.email

          AND old.phone
              IS NOT DISTINCT FROM current.phone

          AND old.city
              IS NOT DISTINCT FROM current.city

          AND old.region
              IS NOT DISTINCT FROM current.region

          AND old.segment
              IS NOT DISTINCT FROM current.segment

          AND old.registration_date
              IS NOT DISTINCT FROM current.registration_date

        ORDER BY old.customer_id
        """
    )

    duplicates = cur.fetchall()

    if not duplicates:
        print("No identical duplicate versions found.")
        return 0

    repaired = 0

    for old_key, current_key, customer_id in duplicates:

        # Move any fact references from the redundant key
        # to the original customer key.

        cur.execute(
            """
            UPDATE gold.fact_sales
            SET customer_key = %s
            WHERE customer_key = %s
            """,
            (old_key, current_key)
        )

        # Remove the redundant current version.

        cur.execute(
            """
            DELETE FROM gold.dim_customer
            WHERE customer_key = %s
              AND customer_id = %s
              AND is_current = TRUE
            """,
            (current_key, customer_id)
        )

        if cur.rowcount != 1:
            raise ValueError(
                f"Could not safely remove duplicate version "
                f"for customer {customer_id}."
            )

        # Restore the original customer version.

        cur.execute(
            """
            UPDATE gold.dim_customer
            SET
                effective_to = NULL,
                is_current = TRUE
            WHERE customer_key = %s
              AND customer_id = %s
              AND is_current = FALSE
            """,
            (old_key, customer_id)
        )

        if cur.rowcount != 1:
            raise ValueError(
                f"Could not restore original version "
                f"for customer {customer_id}."
            )

        repaired += 1

        if repaired % 10000 == 0:
            print(
                f"Repaired {repaired:,} customer versions..."
            )

    print(
        f"Identical duplicate versions repaired: {repaired:,}"
    )

    return repaired


# ============================================================
# 5. CUSTOMER DIMENSION - SCD TYPE 2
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

    if customers["customer_id"].isna().any():
        raise ValueError(
            "Missing customer_id found."
        )

    if customers["customer_id"].duplicated().any():
        raise ValueError(
            "Duplicate customer_id found in Silver customers."
        )

    inserted = 0
    updated = 0
    unchanged = 0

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
                effective_from
            FROM gold.dim_customer
            WHERE customer_id = %s
              AND is_current = TRUE
            """,
            (customer_id,)
        )

        existing = cur.fetchone()

        # ----------------------------------------------------
        # New customer
        # ----------------------------------------------------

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
            continue

        customer_key = existing[0]
        effective_from = existing[1]

        # ----------------------------------------------------
        # Compare directly inside PostgreSQL.
        # IS DISTINCT FROM handles NULL values correctly.
        # ----------------------------------------------------

        cur.execute(
            """
            SELECT
                first_name IS DISTINCT FROM %s
                OR last_name IS DISTINCT FROM %s
                OR email IS DISTINCT FROM %s
                OR phone IS DISTINCT FROM %s::text
                OR city IS DISTINCT FROM %s
                OR region IS DISTINCT FROM %s
                OR segment IS DISTINCT FROM %s
                OR registration_date IS DISTINCT FROM %s
            FROM gold.dim_customer
            WHERE customer_key = %s
            """,
            (
                *new_values,
                customer_key
            )
        )

        comparison = cur.fetchone()

        if comparison is None:
            raise ValueError(
                f"Customer key {customer_key} disappeared "
                f"during comparison."
            )

        has_changed = comparison[0]

        if not has_changed:

            unchanged += 1
            continue

        # A genuine change was detected.
        # The generator has no historical change date,
        # so the new snapshot is effective from today.

        effective_date = date.today()

        if effective_date <= effective_from:

            # Update today's version instead of creating
            # a zero-length or overlapping version.

            cur.execute(
                """
                UPDATE gold.dim_customer
                SET
                    first_name = %s,
                    last_name = %s,
                    email = %s,
                    phone = %s,
                    city = %s,
                    region = %s,
                    segment = %s,
                    registration_date = %s
                WHERE customer_key = %s
                """,
                (
                    *new_values,
                    customer_key
                )
            )

            updated += 1
            continue

        # Expire the previous version.

        cur.execute(
            """
            UPDATE gold.dim_customer
            SET
                effective_to = %s,
                is_current = FALSE
            WHERE customer_key = %s
              AND is_current = TRUE
            """,
            (
                effective_date,
                customer_key
            )
        )

        if cur.rowcount != 1:
            raise ValueError(
                f"Could not expire customer {customer_id}."
            )

        # Insert the new current version.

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

    print(f"New customers: {inserted:,}")
    print(f"Updated customer versions: {updated:,}")
    print(f"Unchanged customers: {unchanged:,}")

    return {
        "inserted": inserted,
        "updated": updated,
        "unchanged": unchanged
    }


# ============================================================
# 6. PRODUCT DIMENSION
# ============================================================

def load_products(cur, products):

    print("\nLoading Product Dimension...")

    if products["product_id"].isna().any():
        raise ValueError("Missing product_id found.")

    if products["product_id"].duplicated().any():
        raise ValueError("Duplicate product_id found.")

    records = []

    for row in products.itertuples(index=False):

        records.append((
            int(row.product_id),
            clean_value(row.product_name),
            clean_value(row.category),
            clean_value(row.sub_category),
            clean_value(row.brand),
            to_decimal(row.unit_price, "product unit_price"),
            to_decimal(row.unit_cost, "product unit_cost")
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

    print(f"Products processed: {len(records):,}")


# ============================================================
# 7. STORE DIMENSION
# ============================================================

def load_stores(cur, stores):

    print("\nLoading Store Dimension...")

    if stores["store_id"].isna().any():
        raise ValueError("Missing store_id found.")

    if stores["store_id"].duplicated().any():
        raise ValueError("Duplicate store_id found.")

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

    print(f"Stores processed: {len(records):,}")


# ============================================================
# 8. DATE DIMENSION
# ============================================================

def load_dates(cur, orders):

    print("\nLoading Date Dimension...")

    dates = pd.to_datetime(
        orders["order_date"],
        errors="coerce"
    ).dropna().dt.normalize()

    if dates.empty:
        raise ValueError(
            "No valid order dates found."
        )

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

    print(f"Dates processed: {len(records):,}")


# ============================================================
# 9. DIMENSION LOOKUPS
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

        customers.setdefault(
            row[0], []
        ).append(
            (row[1], row[2], row[3])
        )

    return products, stores, customers


# ============================================================
# 10. DISCOUNT FORMAT
# ============================================================

def determine_discount_divisor(sales):

    values = pd.to_numeric(
        sales["discount_pct"],
        errors="coerce"
    ).dropna()

    if values.empty:
        raise ValueError(
            "No valid discount_pct values found."
        )

    if (values < 0).any() or (values > 100).any():
        raise ValueError(
            "Invalid discount percentage values found."
        )

    maximum = float(values.max())

    if maximum > 1:

        print(
            "Discount format: percentage points "
            "(5 means 5%)."
        )

        return Decimal("100")

    print(
        "Discount format: decimal fraction "
        "(0.05 means 5%)."
    )

    return Decimal("1")


# ============================================================
# 11. FACT SALES
# ============================================================

def load_fact_sales(cur, orders, sales):

    print("\nPreparing Sales Fact Table...")

    if sales["line_id"].isna().any():
        raise ValueError("Missing line_id in Silver sales.")

    if sales["line_id"].duplicated().any():
        raise ValueError("Duplicate line_id in Silver sales.")

    if orders["order_id"].isna().any():
        raise ValueError("Missing order_id in Silver orders.")

    if orders["order_id"].duplicated().any():
        raise ValueError("Duplicate order_id in Silver orders.")

    discount_divisor = determine_discount_divisor(sales)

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
        how="left",
        validate="many_to_one",
        indicator=True
    )

    missing_orders = int(
        (merged["_merge"] == "left_only").sum()
    )

    merged = merged[
        merged["_merge"] == "both"
    ].drop(columns=["_merge"])

    products, stores, customers = load_dimension_lookups(cur)

    records = []

    skipped_customer = 0
    skipped_product = 0
    skipped_store = 0
    skipped_date = 0
    invalid_values = 0

    for row in merged.itertuples(index=False):

        try:

            order_date = convert_date(row.order_date)

            if order_date is None:
                skipped_date += 1
                continue

            if pd.isna(row.customer_id):
                skipped_customer += 1
                continue

            if pd.isna(row.product_id):
                skipped_product += 1
                continue

            if pd.isna(row.store_id):
                skipped_store += 1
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

            # Customer SCD Type 2 lookup.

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
                order_date.strftime("%Y%m%d")
            )

            # Sales values.

            quantity = int(row.quantity)

            if quantity <= 0:
                invalid_values += 1
                continue

            unit_price = to_decimal(
                row.unit_price,
                "unit_price"
            )

            discount_pct = to_decimal(
                row.discount_pct,
                "discount_pct"
            )

            unit_cost = to_decimal(
                unit_cost,
                "unit_cost"
            )

            if (
                unit_price < 0
                or unit_cost < 0
                or discount_pct < 0
                or discount_pct > 100
            ):
                invalid_values += 1
                continue

            # Project sales calculations.

            gross_amount = (
                Decimal(quantity) * unit_price
            )

            discount_amount = money(
                gross_amount
                * discount_pct
                / discount_divisor
            )

            total_amount = money(
                gross_amount - discount_amount
            )

            cost_amount = money(
                Decimal(quantity) * unit_cost
            )

            profit_amount = money(
                total_amount - cost_amount
            )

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

        except (
            ValueError,
            TypeError,
            InvalidOperation
        ):

            invalid_values += 1
            continue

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

    print("\nFACT SALES SUMMARY")
    print("-" * 45)

    print(f"Prepared fact rows: {len(records):,}")
    print(f"Missing orders: {missing_orders:,}")
    print(f"Missing customer versions: {skipped_customer:,}")
    print(f"Missing products: {skipped_product:,}")
    print(f"Missing stores: {skipped_store:,}")
    print(f"Invalid dates: {skipped_date:,}")
    print(f"Invalid sales values: {invalid_values:,}")

    return {
        "prepared": len(records),
        "missing_orders": missing_orders,
        "skipped_customer": skipped_customer,
        "skipped_product": skipped_product,
        "skipped_store": skipped_store,
        "skipped_date": skipped_date,
        "invalid_values": invalid_values
    }


# ============================================================
# 12. GOLD VALIDATION
# ============================================================

def verify_gold(cur):

    print("\n" + "=" * 60)
    print("GOLD LAYER VALIDATION")
    print("=" * 60)

    tables = [
        "dim_customer",
        "dim_product",
        "dim_store",
        "dim_date",
        "fact_sales"
    ]

    counts = {}

    for table in tables:

        cur.execute(
            f"SELECT COUNT(*) FROM gold.{table}"
        )

        counts[table] = cur.fetchone()[0]

        print(
            f"{table}: {counts[table]:,} rows"
        )

    # Current customer versions.

    cur.execute(
        """
        SELECT COUNT(*)
        FROM gold.dim_customer
        WHERE is_current = TRUE
        """
    )

    current_customers = cur.fetchone()[0]

    print(
        f"Current customers: {current_customers:,}"
    )

    # Multiple current versions.

    cur.execute(
        """
        SELECT COUNT(*)
        FROM (
            SELECT customer_id
            FROM gold.dim_customer
            WHERE is_current = TRUE
            GROUP BY customer_id
            HAVING COUNT(*) > 1
        ) x
        """
    )

    multiple_current = cur.fetchone()[0]

    print(
        f"Customers with multiple current versions: "
        f"{multiple_current}"
    )

    # Duplicate fact IDs.

    cur.execute(
        """
        SELECT COUNT(*)
        FROM (
            SELECT line_id
            FROM gold.fact_sales
            GROUP BY line_id
            HAVING COUNT(*) > 1
        ) x
        """
    )

    duplicate_facts = cur.fetchone()[0]

    print(
        f"Duplicate fact line IDs: {duplicate_facts}"
    )

    # Missing dimension references.

    cur.execute(
        """
        SELECT COUNT(*)
        FROM gold.fact_sales f

        LEFT JOIN gold.dim_customer c
            ON f.customer_key = c.customer_key

        LEFT JOIN gold.dim_product p
            ON f.product_key = p.product_key

        LEFT JOIN gold.dim_store s
            ON f.store_key = s.store_key

        LEFT JOIN gold.dim_date d
            ON f.date_key = d.date_key

        WHERE
            c.customer_key IS NULL
            OR p.product_key IS NULL
            OR s.store_key IS NULL
            OR d.date_key IS NULL
        """
    )

    missing_references = cur.fetchone()[0]

    print(
        f"Fact rows with missing dimension references: "
        f"{missing_references}"
    )

    # Fail the transaction if validation fails.

    if multiple_current:
        raise ValueError(
            "Multiple current customer versions detected."
        )

    if duplicate_facts:
        raise ValueError(
            "Duplicate fact line IDs detected."
        )

    if missing_references:
        raise ValueError(
            "Missing dimension references detected."
        )

    return counts


# ============================================================
# 13. MAIN FUNCTION
# ============================================================

def main():

    print("\n" + "=" * 60)
    print("BRIGHTCART - SILVER TO GOLD")
    print("=" * 60)

    data = read_silver_files()

    conn = get_connection()

    try:

        # All database changes happen in one transaction.
        # If an operation fails, the transaction is rolled back.

        with conn:

            with conn.cursor() as cur:

                # Repair identical versions created by the
                # previous incorrect customer comparison.

               

                # Load dimensions.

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

                # Load sales facts.

                load_fact_sales(
                    cur,
                    data["orders"],
                    data["sales"]
                )

                # Validate Gold.

                verify_gold(cur)

        print("\n" + "=" * 60)
        print("SILVER TO GOLD COMPLETED SUCCESSFULLY")
        print("=" * 60)

    except Exception:

        print("\nGOLD LOADING FAILED.")
        print("Database transaction rolled back.")

        raise

    finally:

        conn.close()


# ============================================================
# 14. EXECUTION
# ============================================================

if __name__ == "__main__":
    main()
