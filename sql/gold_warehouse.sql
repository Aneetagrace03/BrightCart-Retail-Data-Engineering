
-- =====================================================
-- BRIGHTCART RETAIL DATA WAREHOUSE
-- GOLD STAR SCHEMA
-- =====================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. CUSTOMER DIMENSION (SCD TYPE 2)

CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(150),
    phone VARCHAR(30),
    city VARCHAR(100),
    region VARCHAR(100),
    segment VARCHAR(50),
    registration_date DATE,
    effective_from DATE NOT NULL,
    effective_to DATE,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    CONSTRAINT chk_customer_effective_dates
        CHECK (effective_to IS NULL OR effective_to > effective_from)
);

CREATE UNIQUE INDEX IF NOT EXISTS
    uq_dim_customer_current
ON gold.dim_customer(customer_id)
WHERE is_current = TRUE;


-- 2. PRODUCT DIMENSION

CREATE TABLE IF NOT EXISTS gold.dim_product (
    product_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id BIGINT NOT NULL UNIQUE,
    product_name VARCHAR(150),
    category VARCHAR(100),
    sub_category VARCHAR(100),
    brand VARCHAR(100),
    unit_price NUMERIC(12,2),
    unit_cost NUMERIC(12,2)
);


-- 3. STORE DIMENSION

CREATE TABLE IF NOT EXISTS gold.dim_store (
    store_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    store_id BIGINT NOT NULL UNIQUE,
    store_name VARCHAR(150),
    city VARCHAR(100),
    region VARCHAR(100),
    store_type VARCHAR(50),
    opened_date DATE
);


-- 4. DATE DIMENSION

CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key INTEGER PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    day_number SMALLINT,
    day_name VARCHAR(12),
    week_number SMALLINT,
    month_number SMALLINT,
    month_name VARCHAR(12),
    quarter_number SMALLINT,
    year_number SMALLINT,
    is_weekend BOOLEAN
);


-- 5. SALES FACT TABLE

CREATE TABLE IF NOT EXISTS gold.fact_sales (
    sales_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    line_id BIGINT NOT NULL UNIQUE,
    order_id BIGINT NOT NULL,

    customer_key BIGINT NOT NULL
        REFERENCES gold.dim_customer(customer_key),

    product_key BIGINT NOT NULL
        REFERENCES gold.dim_product(product_key),

    store_key BIGINT NOT NULL
        REFERENCES gold.dim_store(store_key),

    date_key INTEGER NOT NULL
        REFERENCES gold.dim_date(date_key),

    channel VARCHAR(50),

    quantity INTEGER NOT NULL,
    unit_price NUMERIC(12,2) NOT NULL,
    discount_amount NUMERIC(16,2) NOT NULL,
    total_amount NUMERIC(16,2) NOT NULL,
    cost_amount NUMERIC(16,2) NOT NULL,
    profit_amount NUMERIC(16,2) NOT NULL
);


-- 6. INDEXES

CREATE INDEX IF NOT EXISTS idx_fact_sales_customer
ON gold.fact_sales(customer_key);

CREATE INDEX IF NOT EXISTS idx_fact_sales_product
ON gold.fact_sales(product_key);

CREATE INDEX IF NOT EXISTS idx_fact_sales_store
ON gold.fact_sales(store_key);

CREATE INDEX IF NOT EXISTS idx_fact_sales_date
ON gold.fact_sales(date_key);


-- 7. USEFUL ANALYTICAL VIEWS

CREATE OR REPLACE VIEW gold.vw_monthly_revenue AS
SELECT
    d.year_number,
    d.month_number,
    d.month_name,
    ROUND(SUM(f.total_amount), 2) AS revenue,
    SUM(f.quantity) AS units_sold,
    COUNT(DISTINCT f.order_id) AS orders
FROM gold.fact_sales f
JOIN gold.dim_date d
    ON f.date_key = d.date_key
GROUP BY
    d.year_number,
    d.month_number,
    d.month_name;


CREATE OR REPLACE VIEW gold.vw_product_performance AS
SELECT
    p.category,
    p.product_name,
    SUM(f.quantity) AS units_sold,
    ROUND(SUM(f.total_amount), 2) AS revenue,
    ROUND(SUM(f.profit_amount), 2) AS profit
FROM gold.fact_sales f
JOIN gold.dim_product p
    ON f.product_key = p.product_key
GROUP BY
    p.category,
    p.product_name;


CREATE OR REPLACE VIEW gold.vw_regional_performance AS
SELECT
    s.region,
    s.city,
    ROUND(SUM(f.total_amount), 2) AS revenue,
    COUNT(DISTINCT f.order_id) AS orders
FROM gold.fact_sales f
JOIN gold.dim_store s
    ON f.store_key = s.store_key
GROUP BY
    s.region,
    s.city;


-- =====================================================
-- END OF GOLD SCHEMA CREATION
-- =====================================================
