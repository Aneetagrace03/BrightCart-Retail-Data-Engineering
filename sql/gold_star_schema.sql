
-- ============================================================
-- BRIGHTCART RETAIL DATA ENGINEERING PROJECT
-- GOLD LAYER - DIMENSIONAL STAR SCHEMA
-- PostgreSQL 16
-- ============================================================

-- Create Gold schema if it does not exist
CREATE SCHEMA IF NOT EXISTS gold;


-- ============================================================
-- 1. DIM_CUSTOMER
-- SCD TYPE 2 CUSTOMER DIMENSION
-- ============================================================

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
        CHECK (
            effective_to IS NULL
            OR effective_to > effective_from
        )
);

-- Only one current version per customer
CREATE UNIQUE INDEX IF NOT EXISTS
    uq_dim_customer_current
ON gold.dim_customer(customer_id)
WHERE is_current = TRUE;

-- Customer history lookup index
CREATE INDEX IF NOT EXISTS
    idx_dim_customer_history
ON gold.dim_customer(customer_id, effective_from, effective_to);


-- ============================================================
-- 2. DIM_PRODUCT
-- ============================================================

CREATE TABLE IF NOT EXISTS gold.dim_product (

    product_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    product_id BIGINT NOT NULL UNIQUE,

    product_name VARCHAR(150),
    category VARCHAR(100),
    sub_category VARCHAR(100),
    brand VARCHAR(150),

    unit_price NUMERIC(12,2),
    unit_cost NUMERIC(12,2)

);


-- ============================================================
-- 3. DIM_STORE
-- ============================================================

CREATE TABLE IF NOT EXISTS gold.dim_store (

    store_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    store_id BIGINT NOT NULL UNIQUE,

    store_name VARCHAR(150),
    city VARCHAR(100),
    region VARCHAR(100),
    store_type VARCHAR(50),

    opened_date DATE

);


-- ============================================================
-- 4. DIM_DATE
-- ============================================================

CREATE TABLE IF NOT EXISTS gold.dim_date (

    date_key INTEGER PRIMARY KEY,

    "date" DATE NOT NULL UNIQUE,

    day_number SMALLINT,
    day_name VARCHAR(12),

    week_number SMALLINT,

    month_number SMALLINT,
    month_name VARCHAR(12),

    quarter_number SMALLINT,
    year_number SMALLINT,

    is_weekend BOOLEAN

);


-- ============================================================
-- 5. FACT_SALES
-- GRAIN: ONE ROW PER ORDER LINE
-- ============================================================

CREATE TABLE IF NOT EXISTS gold.fact_sales (

    sales_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    customer_key BIGINT NOT NULL,
    product_key BIGINT NOT NULL,
    store_key BIGINT NOT NULL,
    date_key INTEGER NOT NULL,

    order_id BIGINT NOT NULL,
    line_id BIGINT NOT NULL UNIQUE,

    channel VARCHAR(50),

    quantity INTEGER NOT NULL,

    unit_price NUMERIC(12,2) NOT NULL,

    discount_amount NUMERIC(16,2) NOT NULL,

    total_amount NUMERIC(16,2) NOT NULL,

    cost_amount NUMERIC(16,2) NOT NULL,

    profit_amount NUMERIC(16,2) NOT NULL,

    -- Dimension relationships

    CONSTRAINT fk_fact_customer
        FOREIGN KEY (customer_key)
        REFERENCES gold.dim_customer(customer_key),

    CONSTRAINT fk_fact_product
        FOREIGN KEY (product_key)
        REFERENCES gold.dim_product(product_key),

    CONSTRAINT fk_fact_store
        FOREIGN KEY (store_key)
        REFERENCES gold.dim_store(store_key),

    CONSTRAINT fk_fact_date
        FOREIGN KEY (date_key)
        REFERENCES gold.dim_date(date_key),

    -- Basic data validation

    CONSTRAINT chk_fact_quantity
        CHECK (quantity > 0),

    CONSTRAINT chk_fact_unit_price
        CHECK (unit_price >= 0),

    CONSTRAINT chk_fact_discount
        CHECK (discount_amount >= 0),

    CONSTRAINT chk_fact_total
        CHECK (total_amount >= 0),

    CONSTRAINT chk_fact_cost
        CHECK (cost_amount >= 0)

);


-- ============================================================
-- 6. FACT TABLE INDEXES
-- ============================================================

CREATE INDEX IF NOT EXISTS
    idx_fact_sales_customer
ON gold.fact_sales(customer_key);

CREATE INDEX IF NOT EXISTS
    idx_fact_sales_product
ON gold.fact_sales(product_key);

CREATE INDEX IF NOT EXISTS
    idx_fact_sales_store
ON gold.fact_sales(store_key);

CREATE INDEX IF NOT EXISTS
    idx_fact_sales_date
ON gold.fact_sales(date_key);

CREATE INDEX IF NOT EXISTS
    idx_fact_sales_order
ON gold.fact_sales(order_id);


-- ============================================================
-- 7. COMPLETION MESSAGE
-- ============================================================

SELECT
    table_name,
    table_type
FROM information_schema.tables
WHERE table_schema = 'gold'
  AND table_name IN (
      'dim_customer',
      'dim_product',
      'dim_store',
      'dim_date',
      'fact_sales'
  )
ORDER BY table_name;


-- ============================================================
-- END OF GOLD STAR SCHEMA
-- ============================================================
