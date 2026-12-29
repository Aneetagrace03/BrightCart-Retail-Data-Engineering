
-- RETAIL DATA ENGINEERING PROJECT
-- Create raw staging tables
-- Dirty records must be allowed into staging.

CREATE SCHEMA IF NOT EXISTS staging;

-- Remove old staging tables if they exist.
-- Run this only before importing data you need to preserve.

DROP TABLE IF EXISTS staging.sales_details CASCADE;
DROP TABLE IF EXISTS staging.orders CASCADE;
DROP TABLE IF EXISTS staging.products CASCADE;
DROP TABLE IF EXISTS staging.stores CASCADE;
DROP TABLE IF EXISTS staging.customers CASCADE;

-- 1. CUSTOMERS
CREATE TABLE staging.customers (
    customer_id INTEGER,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    email VARCHAR(150),
    phone VARCHAR(50),
    city VARCHAR(100),
    region VARCHAR(50),
    segment VARCHAR(30),
    registration_date DATE
);

-- 2. PRODUCTS
CREATE TABLE staging.products (
    product_id INTEGER,
    product_name VARCHAR(150),
    category VARCHAR(100),
    sub_category VARCHAR(100),
    brand VARCHAR(150),
    unit_price NUMERIC(12,2),
    unit_cost NUMERIC(12,2)
);

-- 3. STORES
CREATE TABLE staging.stores (
    store_id INTEGER,
    store_name VARCHAR(150),
    city VARCHAR(100),
    region VARCHAR(50),
    store_type VARCHAR(30),
    opened_date DATE
);

-- 4. ORDERS
-- TEXT preserves invalid and inconsistent dates.

CREATE TABLE staging.orders (
    order_id BIGINT,
    customer_id INTEGER,
    store_id INTEGER,
    order_date TEXT,
    channel VARCHAR(30),
    payment_method VARCHAR(50)
);

-- 5. SALES DETAILS

CREATE TABLE staging.sales_details (
    line_id BIGINT,
    order_id BIGINT,
    product_id INTEGER,
    quantity INTEGER,
    unit_price NUMERIC(12,2),
    discount_pct NUMERIC(5,2)
);

-- VERIFY TABLES

SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'staging'
ORDER BY table_name;

-- VERIFY COLUMNS

SELECT
    table_name,
    column_name,
    data_type
FROM information_schema.columns
WHERE table_schema = 'staging'
ORDER BY table_name, ordinal_position;

-- VERIFY INITIAL ROW COUNTS

SELECT 'customers' AS table_name, COUNT(*) AS total_rows
FROM staging.customers

UNION ALL

SELECT 'products', COUNT(*)
FROM staging.products

UNION ALL

SELECT 'stores', COUNT(*)
FROM staging.stores

UNION ALL

SELECT 'orders', COUNT(*)
FROM staging.orders

UNION ALL

SELECT 'sales_details', COUNT(*)
FROM staging.sales_details;


-- ============================================================
-- AUDIT SCHEMA AND PIPELINE RUNS
-- ============================================================

CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (

    run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    pipeline_name VARCHAR(150) NOT NULL,

    layer_name VARCHAR(50) NOT NULL,

    start_time TIMESTAMP NOT NULL,

    end_time TIMESTAMP,

    source_rows BIGINT DEFAULT 0,

    target_rows BIGINT DEFAULT 0,

    status VARCHAR(20) NOT NULL,

    load_type VARCHAR(20) DEFAULT 'FULL',

    error_message TEXT,

    CONSTRAINT chk_pipeline_status
        CHECK (status IN ('SUCCESS', 'FAILED', 'RUNNING')),

    CONSTRAINT chk_load_type
        CHECK (load_type IN ('FULL', 'INCREMENTAL'))
);

-- Verify audit table

SELECT *
FROM information_schema.tables
WHERE table_schema = 'audit';
