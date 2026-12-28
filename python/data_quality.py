from db import get_connection


def run_data_quality_checks():
    conn = get_connection()
    cur = conn.cursor()

    checks = []

    try:
        # 1. Check fact table row count
        cur.execute("""
            SELECT COUNT(*)
            FROM gold.fact_sales;
        """)
        count = cur.fetchone()[0]

        checks.append((
            "Fact table contains records",
            count > 0,
            f"Rows: {count}"
        ))

        # 2. Check duplicate line IDs
        cur.execute("""
            SELECT COUNT(*)
            FROM (
                SELECT line_id
                FROM gold.fact_sales
                GROUP BY line_id
                HAVING COUNT(*) > 1
            ) duplicates;
        """)
        duplicates = cur.fetchone()[0]

        checks.append((
            "No duplicate sales line IDs",
            duplicates == 0,
            f"Duplicate IDs: {duplicates}"
        ))

        # 3. Check missing dimension references
        cur.execute("""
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
            WHERE c.customer_key IS NULL
               OR p.product_key IS NULL
               OR s.store_key IS NULL
               OR d.date_key IS NULL;
        """)
        missing_refs = cur.fetchone()[0]

        checks.append((
            "All fact dimension references are valid",
            missing_refs == 0,
            f"Invalid references: {missing_refs}"
        ))

        # 4. Check profit calculation
        cur.execute("""
            SELECT COUNT(*)
            FROM gold.fact_sales
            WHERE profit_amount <>
                  total_amount - cost_amount;
        """)
        incorrect_profit = cur.fetchone()[0]

        checks.append((
            "Profit calculation is correct",
            incorrect_profit == 0,
            f"Incorrect rows: {incorrect_profit}"
        ))

        # 5. Check revenue calculation
        cur.execute("""
            SELECT COUNT(*)
            FROM gold.fact_sales
            WHERE total_amount + discount_amount <>
                  quantity * unit_price;
        """)
        incorrect_revenue = cur.fetchone()[0]

        checks.append((
            "Revenue calculation is correct",
            incorrect_revenue == 0,
            f"Incorrect rows: {incorrect_revenue}"
        ))

        # 6. Check one current customer version
        cur.execute("""
            SELECT COUNT(*)
            FROM (
                SELECT customer_id
                FROM gold.dim_customer
                GROUP BY customer_id
                HAVING COUNT(*) FILTER (
                    WHERE is_current = TRUE
                ) <> 1
            ) invalid_customers;
        """)
        invalid_customers = cur.fetchone()[0]

        checks.append((
            "Each customer has exactly one current version",
            invalid_customers == 0,
            f"Invalid customers: {invalid_customers}"
        ))

        # Print results
        print("\n" + "=" * 65)
        print("BRIGHTCART DATA QUALITY REPORT")
        print("=" * 65)

        for name, passed, details in checks:
            status = "PASS" if passed else "FAIL"
            print(f"[{status}] {name} - {details}")

        passed_count = sum(1 for item in checks if item[1])

        print("-" * 65)
        print(f"Passed: {passed_count}/{len(checks)}")
        print("=" * 65)

        if passed_count != len(checks):
            raise RuntimeError("One or more data quality checks failed.")

    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    run_data_quality_checks()