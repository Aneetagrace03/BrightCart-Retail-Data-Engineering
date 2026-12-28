-- =====================================================
-- RETAIL DATA ENGINEERING PROJECT
-- ADVANCED SQL QUERIES
-- File: advanced_queries.sql
-- Database: retail_db
-- Schema: staging
-- =====================================================


-- QUERY 1: MONTHLY REVENUE TRENDS
-- Calculate monthly revenue from sales.

SELECT
    DATE_TRUNC('month', TO_DATE(o.order_date, 'YYYY-MM-DD')) AS month,
    SUM(s.quantity * s.unit_price * (1 - s.discount_pct / 100.0))
        AS monthly_revenue
FROM staging.orders o
JOIN staging.sales_details s
    ON o.order_id = s.order_id
WHERE o.order_date ~ '^\d{4}-\d{2}-\d{2}$'
GROUP BY month
ORDER BY month;


-- QUERY 2: TOP 10 SELLING PRODUCTS
-- Find products with the highest sales quantity.

SELECT
    p.product_id,
    p.product_name,
    SUM(s.quantity) AS total_quantity_sold
FROM staging.products p
JOIN staging.sales_details s
    ON p.product_id = s.product_id
WHERE s.quantity > 0
GROUP BY p.product_id, p.product_name
ORDER BY total_quantity_sold DESC
LIMIT 10;


-- QUERY 3: TOP PRODUCTS PER CATEGORY
-- Rank products within each category.

WITH product_sales AS (
    SELECT
        p.category,
        p.product_id,
        p.product_name,
        SUM(s.quantity) AS total_quantity
    FROM staging.products p
    JOIN staging.sales_details s
        ON p.product_id = s.product_id
    WHERE s.quantity > 0
    GROUP BY p.category, p.product_id, p.product_name
),
ranked_products AS (
    SELECT
        *,
        RANK() OVER (
            PARTITION BY category
            ORDER BY total_quantity DESC
        ) AS product_rank
    FROM product_sales
)
SELECT *
FROM ranked_products
WHERE product_rank <= 3
ORDER BY category, product_rank;


-- QUERY 4: CUSTOMER RANKINGS
-- Rank customers according to their total spending.

SELECT
    o.customer_id,
    SUM(
        s.quantity * s.unit_price *
        (1 - s.discount_pct / 100.0)
    ) AS total_spending,
    RANK() OVER (
        ORDER BY SUM(
            s.quantity * s.unit_price *
            (1 - s.discount_pct / 100.0)
        ) DESC
    ) AS customer_rank
FROM staging.orders o
JOIN staging.sales_details s
    ON o.order_id = s.order_id
WHERE o.customer_id IS NOT NULL
  AND s.quantity > 0
GROUP BY o.customer_id
ORDER BY customer_rank;


-- QUERY 5: MONTH-OVER-MONTH REVENUE GROWTH
-- Compare revenue with the previous month.

WITH monthly_sales AS (
    SELECT
        DATE_TRUNC(
            'month',
            TO_DATE(o.order_date, 'YYYY-MM-DD')
        ) AS month,
        SUM(
            s.quantity * s.unit_price *
            (1 - s.discount_pct / 100.0)
        ) AS revenue
    FROM staging.orders o
    JOIN staging.sales_details s
        ON o.order_id = s.order_id
    WHERE o.order_date ~ '^\d{4}-\d{2}-\d{2}$'
    GROUP BY month
),
previous_month AS (
    SELECT
        month,
        revenue,
        LAG(revenue) OVER (
            ORDER BY month
        ) AS previous_revenue
    FROM monthly_sales
)
SELECT
    month,
    revenue,
    previous_revenue,
    ROUND(
        (revenue - previous_revenue) * 100.0 /
        NULLIF(previous_revenue, 0),
        2
    ) AS growth_percentage
FROM previous_month
ORDER BY month;


-- QUERY 6: RUNNING TOTAL OF REVENUE
-- Calculate cumulative revenue month by month.

WITH monthly_sales AS (
    SELECT
        DATE_TRUNC(
            'month',
            TO_DATE(o.order_date, 'YYYY-MM-DD')
        ) AS month,
        SUM(
            s.quantity * s.unit_price *
            (1 - s.discount_pct / 100.0)
        ) AS revenue
    FROM staging.orders o
    JOIN staging.sales_details s
        ON o.order_id = s.order_id
    WHERE o.order_date ~ '^\d{4}-\d{2}-\d{2}$'
    GROUP BY month
)
SELECT
    month,
    revenue,
    SUM(revenue) OVER (
        ORDER BY month
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_total
FROM monthly_sales
ORDER BY month;


-- QUERY 7: YEARLY REVENUE COMPARISON

SELECT
    EXTRACT(
        YEAR FROM TO_DATE(o.order_date, 'YYYY-MM-DD')
    ) AS sales_year,
    SUM(
        s.quantity * s.unit_price *
        (1 - s.discount_pct / 100.0)
    ) AS yearly_revenue
FROM staging.orders o
JOIN staging.sales_details s
    ON o.order_id = s.order_id
WHERE o.order_date ~ '^\d{4}-\d{2}-\d{2}$'
GROUP BY sales_year
ORDER BY sales_year;


-- QUERY 8: REVENUE BY REGION

SELECT
    st.region,
    SUM(
        s.quantity * s.unit_price *
        (1 - s.discount_pct / 100.0)
    ) AS total_revenue
FROM staging.orders o
JOIN staging.sales_details s
    ON o.order_id = s.order_id
JOIN staging.stores st
    ON o.store_id = st.store_id
WHERE s.quantity > 0
GROUP BY st.region
ORDER BY total_revenue DESC;


-- QUERY 9: SALES BY CHANNEL

SELECT
    o.channel,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(
        s.quantity * s.unit_price *
        (1 - s.discount_pct / 100.0)
    ) AS revenue
FROM staging.orders o
JOIN staging.sales_details s
    ON o.order_id = s.order_id
GROUP BY o.channel
ORDER BY revenue DESC;


-- QUERY 10: CATEGORY-WISE REVENUE

SELECT
    p.category,
    SUM(
        s.quantity * s.unit_price *
        (1 - s.discount_pct / 100.0)
    ) AS category_revenue
FROM staging.products p
JOIN staging.sales_details s
    ON p.product_id = s.product_id
WHERE s.quantity > 0
GROUP BY p.category
ORDER BY category_revenue DESC;


-- =====================================================
-- QUERY PERFORMANCE TESTING
-- =====================================================

-- PERFORMANCE TEST 1: Orders by customer
-- Run EXPLAIN ANALYZE before creating the index.

EXPLAIN ANALYZE
SELECT *
FROM staging.orders
WHERE customer_id = 100;


-- Create index on customer_id.

CREATE INDEX IF NOT EXISTS idx_orders_customer_id
ON staging.orders(customer_id);


-- Run the same query again and record execution time.

EXPLAIN ANALYZE
SELECT *
FROM staging.orders
WHERE customer_id = 100;


-- PERFORMANCE TEST 2: Sales details by order
-- Run EXPLAIN ANALYZE before creating the index.

EXPLAIN ANALYZE
SELECT *
FROM staging.sales_details
WHERE order_id = 100;


-- Create index on order_id.

CREATE INDEX IF NOT EXISTS idx_sales_order_id
ON staging.sales_details(order_id);


-- Run the same query again and record execution time.

EXPLAIN ANALYZE
SELECT *
FROM staging.sales_details
WHERE order_id = 100;


-- =====================================================
-- END OF ADVANCED SQL QUERIES
-- =====================================================