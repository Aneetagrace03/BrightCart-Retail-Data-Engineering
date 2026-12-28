
import argparse
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker


ROOT = Path(__file__).resolve().parents[1]

CITIES = [
    "Mumbai", "Delhi", "Kochi", "Chennai",
    "Bengaluru", "Hyderabad", "Kolkata",
    "Pune", "Thrissur", "Kozhikode"
]

REGIONS = ["South", "West", "North", "East"]

CATEGORIES = [
    "Electronics", "Home & Kitchen", "Fashion",
    "Grocery", "Sports", "Beauty", "Books", "Toys"
]

SUB_CATEGORIES = [
    "Premium", "Standard", "Essential", "Accessories"
]

BRANDS = [
    "Northstar", "UrbanLeaf", "Apex",
    "DailyOne", "Nova"
]


def parse_arguments():

    parser = argparse.ArgumentParser(
        description="Generate reproducible BrightCart retail data."
    )

    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--lines", type=int, default=1_000_000)
    parser.add_argument("--out", type=str, default=str(ROOT / "data" / "source"))

    parser.add_argument("--orders", type=int, default=400_000)
    parser.add_argument("--customers", type=int, default=50_000)
    parser.add_argument("--products", type=int, default=1_000)
    parser.add_argument("--stores", type=int, default=25)

    args = parser.parse_args()

    if min(args.orders, args.customers, args.products, args.stores) < 1:
        parser.error("All dataset sizes must be positive.")

    if not args.orders <= args.lines <= args.orders * 6:
        parser.error("Lines must be between orders and six times orders.")

    return args


def generate_customers(args, rng, fake):

    n = args.customers

    ids = np.arange(1, n + 1)

    registration_dates = pd.to_datetime(
        rng.integers(
            pd.Timestamp("2021-01-01").value // 10**9,
            pd.Timestamp("2023-01-01").value // 10**9,
            n
        ),
        unit="s"
    ).strftime("%Y-%m-%d")

    customers = pd.DataFrame({
        "customer_id": ids,
        "first_name": [fake.first_name() for _ in range(n)],
        "last_name": [fake.last_name() for _ in range(n)],
        "email": [f"customer{i}@example.com" for i in ids],
        "phone": [fake.phone_number()[:20] for _ in range(n)],
        "city": rng.choice(CITIES, n),
        "region": rng.choice(REGIONS, n),
        "segment": rng.choice(["Regular", "Premium"], n, p=[0.75, 0.25]),
        "registration_date": registration_dates
    })

    messy_count = round(n * 0.02)

    messy_indices = rng.choice(n, messy_count, replace=False)

    transformations = [
        lambda x: " " + x.lower(),
        lambda x: x.upper(),
        lambda x: x + " ",
        lambda x: " " + x + " "
    ]

    for i, index in enumerate(messy_indices):
        customers.at[index, "city"] = transformations[i % 4](
            customers.at[index, "city"]
        )

    duplicate_count = round(n * 0.01)

    duplicates = customers.iloc[:duplicate_count].copy()

    duplicates["customer_id"] = np.arange(
        n + 1, n + duplicate_count + 1
    )

    duplicates["email"] = (
        duplicates["email"].str.upper()
        .apply(lambda x: " " + x + " ")
    )

    customers = pd.concat(
        [customers, duplicates],
        ignore_index=True
    )

    return customers, {
        "duplicate_customers": duplicate_count,
        "messy_city_names": messy_count
    }


def generate_products(args, rng):

    n = args.products

    categories = rng.choice(CATEGORIES, n)

    prices = np.round(rng.uniform(50, 25000, n), 2)

    margin_ranges = {
        "Electronics": (0.15, 0.30),
        "Home & Kitchen": (0.25, 0.45),
        "Fashion": (0.35, 0.60),
        "Grocery": (0.15, 0.30),
        "Sports": (0.25, 0.45),
        "Beauty": (0.35, 0.60),
        "Books": (0.20, 0.40),
        "Toys": (0.25, 0.50)
    }

    margins = np.array([
        rng.uniform(*margin_ranges[c]) for c in categories
    ])

    costs = np.round(prices * (1 - margins), 2)

    products = pd.DataFrame({
        "product_id": np.arange(1, n + 1),
        "product_name": [
            f"{category} Product {i:04d}"
            for i, category in enumerate(categories, 1)
        ],
        "category": categories,
        "sub_category": rng.choice(SUB_CATEGORIES, n),
        "brand": rng.choice(BRANDS, n),
        "unit_price": prices,
        "unit_cost": costs
    })

    original_prices = prices.copy()

    bad_count = round(n * 0.005)

    bad_indices = rng.choice(n, bad_count, replace=False)

    missing_count = bad_count // 2
    wrong_count = bad_count - missing_count

    missing_indices = bad_indices[:missing_count]
    wrong_indices = bad_indices[missing_count:]

    products.loc[missing_indices, "unit_price"] = np.nan

    products.loc[wrong_indices, "unit_price"] = np.round(
        products.loc[wrong_indices, "unit_cost"] - 5, 2
    )

    return products, original_prices, {
        "missing_or_wrong_prices": bad_count,
        "missing_product_prices": missing_count,
        "wrong_product_prices": wrong_count
    }


def generate_stores(args, rng):

    n = args.stores

    flagship_count = n // 5
    standard_count = (n * 12) // 25

    store_types = (
        ["Flagship"] * flagship_count
        + ["Standard"] * standard_count
    )

    while len(store_types) < n:
        store_types.append("Express")

    store_types = np.array(store_types)
    rng.shuffle(store_types)

    store_regions = np.array([
        REGIONS[i % len(REGIONS)] for i in range(n)
    ])

    rng.shuffle(store_regions)

    stores = pd.DataFrame({
        "store_id": np.arange(1, n + 1),
        "store_name": [
            f"Retail Store {i:02d}" for i in range(1, n + 1)
        ],
        "city": rng.choice(CITIES, n),
        "region": store_regions,
        "store_type": store_types,
        "opened_date": pd.to_datetime(
            rng.integers(
                pd.Timestamp("2010-01-01").value // 10**9,
                pd.Timestamp("2023-01-01").value // 10**9,
                n
            ),
            unit="s"
        ).strftime("%Y-%m-%d")
    })

    return stores


def generate_orders(args, rng, stores):

    n = args.orders

    order_ids = np.arange(1, n + 1, dtype=np.int64)

    all_dates = pd.date_range(
        "2023-01-01", "2025-12-31", freq="D"
    )

    year_weights = {2023: 1.00, 2024: 1.08, 2025: 1.16}

    date_weights = np.array([
        year_weights[d.year]
        * (1.55 if d.month in [11, 12] else 1.0)
        * (1.25 if d.weekday() >= 5 else 1.0)
        for d in all_dates
    ], dtype=float)

    date_weights /= date_weights.sum()

    selected_dates = rng.choice(
        all_dates.to_numpy(), size=n, p=date_weights
    )

    customer_ranks = np.arange(1, args.customers + 1)

    customer_weights = 1 / (customer_ranks ** 1.15)
    customer_weights /= customer_weights.sum()

    shuffled_customers = rng.permutation(
        np.arange(1, args.customers + 1)
    )

    order_customers = rng.choice(
        shuffled_customers, size=n, p=customer_weights
    )

    type_weights = {
        "Flagship": 3.0,
        "Standard": 1.5,
        "Express": 0.7
    }

    store_weights = np.array([
        type_weights[t] * (0.40 if r == "East" else 1.0)
        for t, r in zip(stores["store_type"], stores["region"])
    ], dtype=float)

    store_weights /= store_weights.sum()

    order_stores = rng.choice(
        stores["store_id"].to_numpy(),
        size=n,
        p=store_weights
    )

    orders = pd.DataFrame({
        "order_id": order_ids,
        "customer_id": order_customers.astype(object),
        "store_id": order_stores,
        "order_date": pd.to_datetime(selected_dates).strftime("%Y-%m-%d"),
        "channel": rng.choice(
            ["In-store", "Online"], n, p=[0.60, 0.40]
        ),
        "payment_method": rng.choice(
            ["Card", "UPI", "Cash", "Net Banking", "Wallet"], n
        )
    })

    missing_count = round(n * 0.005)
    missing_indices = rng.choice(n, missing_count, replace=False)

    orders.loc[missing_indices, "customer_id"] = None

    bad_date_count = round(n * 0.003)
    bad_date_indices = rng.choice(
        n, bad_date_count, replace=False
    )

    inconsistent_count = bad_date_count // 2
    invalid_count = bad_date_count - inconsistent_count

    for index in bad_date_indices[:inconsistent_count]:
        date = pd.Timestamp(orders.at[index, "order_date"])
        orders.at[index, "order_date"] = date.strftime("%m/%d/%Y")

    for index in bad_date_indices[inconsistent_count:]:
        orders.at[index, "order_date"] = "2024-02-30"

    invalid_store_count = round(n * 0.003)

    invalid_store_indices = rng.choice(
        n, invalid_store_count, replace=False
    )

    orders.loc[
        invalid_store_indices, "store_id"
    ] = args.stores + 999

    issue_counts = {
        "missing_customer_id": missing_count,
        "bad_or_inconsistent_dates": bad_date_count,
        "inconsistent_date_formats": inconsistent_count,
        "impossible_dates": invalid_count,
        "invalid_store_references": invalid_store_count
    }

    return orders, selected_dates, issue_counts


def generate_sales_details(args, rng, original_prices, selected_dates):

    n = args.lines

    base_lines = n // args.orders
    extra_lines = n % args.orders

    line_counts = np.full(
        args.orders, base_lines, dtype=np.int64
    )

    if extra_lines:
        extra_indices = rng.choice(
            args.orders, extra_lines, replace=False
        )
        line_counts[extra_indices] += 1

    order_ids = np.arange(1, args.orders + 1, dtype=np.int64)

    sales_order_ids = np.repeat(order_ids, line_counts)

    # Zipf-like popularity skew.
    ranks = np.arange(1, args.products + 1)
    product_weights = 1 / (ranks ** 1.15)
    product_weights /= product_weights.sum()

    shuffled_products = rng.permutation(
        np.arange(1, args.products + 1)
    )

    product_ids = rng.choice(
        shuffled_products, size=n, p=product_weights
    )

    prices = original_prices[product_ids - 1]

    quantities = rng.integers(1, 9, size=n)

    # Assign discount probabilities by original order month.
    order_months = pd.to_datetime(selected_dates).month.to_numpy()
    line_months = np.repeat(order_months, line_counts)

    no_discount_probability = np.where(
        np.isin(line_months, [11, 12]), 0.55, 0.75
    )

    has_discount = (
        rng.random(n) >= no_discount_probability
    )

    discount_probabilities = np.array([
        [0.40, 0.30, 0.20, 0.10],
        [0.15, 0.25, 0.30, 0.30]
    ])

    discount_choices = np.array([5, 10, 15, 20])

    discount_pct = np.zeros(n, dtype=np.int64)

    discount_indices = np.flatnonzero(has_discount)

    holiday_mask = np.isin(
        line_months[discount_indices], [11, 12]
    )

    normal_indices = discount_indices[~holiday_mask]
    holiday_indices = discount_indices[holiday_mask]

    discount_pct[normal_indices] = rng.choice(
        discount_choices,
        size=len(normal_indices),
        p=discount_probabilities[0]
    )

    discount_pct[holiday_indices] = rng.choice(
        discount_choices,
        size=len(holiday_indices),
        p=discount_probabilities[1]
    )

    sales = pd.DataFrame({
        "line_id": np.arange(1, n + 1, dtype=np.int64),
        "order_id": sales_order_ids,
        "product_id": product_ids,
        "quantity": quantities,
        "unit_price": prices,
        "discount_pct": discount_pct
    })

    # Inject 0.2% invalid quantities.
    invalid_count = round(n * 0.002)

    invalid_indices = rng.choice(
        n, invalid_count, replace=False
    )

    invalid_values = np.where(
        np.arange(invalid_count) % 2 == 0, 0, -1
    )

    sales.loc[invalid_indices, "quantity"] = invalid_values

    # Inject 0.5% exact duplicate transaction rows.
    duplicate_count = round(n * 0.005)

    valid_indices = np.setdiff1d(
        np.arange(n), invalid_indices
    )

    duplicate_indices = rng.choice(
        valid_indices, duplicate_count, replace=False
    )

    duplicates = sales.iloc[duplicate_indices].copy()

    sales = pd.concat(
        [sales, duplicates], ignore_index=True
    )

    return sales, {
        "negative_or_zero_quantity": invalid_count,
        "duplicate_transactions": duplicate_count
    }


def main():

    start_time = time.perf_counter()

    args = parse_arguments()

    output = Path(args.out)
    output.mkdir(parents=True, exist_ok=True)

    rng = np.random.default_rng(args.seed)

    fake = Faker("en_IN")
    Faker.seed(args.seed)
    fake.seed_instance(args.seed)

    print("=" * 65)
    print("BRIGHTCART - RETAIL DATA GENERATION")
    print("=" * 65)

    customers, customer_issues = generate_customers(
        args, rng, fake
    )

    products, original_prices, product_issues = generate_products(
        args, rng
    )

    stores = generate_stores(args, rng)

    orders, selected_dates, order_issues = generate_orders(
        args, rng, stores
    )

    sales, sales_issues = generate_sales_details(
        args, rng, original_prices, selected_dates
    )

    tables = {
        "customers": customers,
        "products": products,
        "stores": stores,
        "orders": orders,
        "sales_details": sales
    }

    print("\nSaving CSV files...")

    for name, dataframe in tables.items():

        dataframe.to_csv(
            output / f"{name}.csv",
            index=False,
            float_format="%.2f",
            lineterminator="\n"
        )

        print(
            f"{name}.csv: {len(dataframe):,} rows"
        )

    # Combine issue counts.
    issues = {
        **customer_issues,
        **product_issues,
        **order_issues,
        **sales_issues
    }

    # Main issue names match the Week 1 manifest.
    manifest = {
        "seed": args.seed,

        "row_counts": {
            name: int(len(dataframe))
            for name, dataframe in tables.items()
        },

        "clean_sales_lines_before_duplicates": int(args.lines),

        "data_quality_issues": {
            "duplicate_customers": issues["duplicate_customers"],
            "messy_city_names": issues["messy_city_names"],
            "missing_customer_id": issues["missing_customer_id"],
            "bad_or_inconsistent_dates": issues[
                "bad_or_inconsistent_dates"
            ],
            "invalid_store_references": issues[
                "invalid_store_references"
            ],
            "negative_or_zero_quantity": issues[
                "negative_or_zero_quantity"
            ],
            "missing_or_wrong_prices": issues[
                "missing_or_wrong_prices"
            ],
            "duplicate_transactions": issues[
                "duplicate_transactions"
            ]
        },

        "additional_issue_details": {
            "missing_product_prices": issues[
                "missing_product_prices"
            ],
            "wrong_product_prices": issues[
                "wrong_product_prices"
            ],
            "inconsistent_date_formats": issues[
                "inconsistent_date_formats"
            ],
            "impossible_dates": issues[
                "impossible_dates"
            ]
        },

        "sales_duplicate_key": [
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_pct"
        ],

        "notes": (
            "Synthetic fictional retail data. "
            "No real company or customer data is used. "
            "The manifest intentionally excludes a changing "
            "generation timestamp to preserve reproducibility."
        )
    }

    manifest_path = output / "_manifest.json"

    manifest_path.write_text(
        json.dumps(manifest, indent=4),
        encoding="utf-8"
    )

    elapsed = time.perf_counter() - start_time

    print("\n" + "=" * 65)
    print("DATA GENERATION SUMMARY")
    print("=" * 65)

    for name, dataframe in tables.items():
        print(f"{name:<18}: {len(dataframe):>12,}")

    print("\nInjected data quality issues:")

    for name, count in manifest["data_quality_issues"].items():
        print(f"{name:<32}: {count:>10,}")

    print("\nClean sales lines before duplicates:", f"{args.lines:,}")
    print("Execution time:", f"{elapsed:.2f} seconds")
    print("Output directory:", output.resolve())
    print("\nDATA GENERATION COMPLETED!")


if __name__ == "__main__":
    main()
