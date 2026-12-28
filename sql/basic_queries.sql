
SELECT *
FROM staging.customers;

SELECT *
FROM staging.customers
LIMIT 10;



SELECT *
FROM staging.customers
WHERE segment = 'Premium';


SELECT DISTINCT city
FROM staging.customers;



SELECT COUNT(*) AS total_customers
FROM staging.customers;



SELECT region, COUNT(*) AS customer_count
FROM staging.customers
GROUP BY region;


SELECT region, COUNT(*) AS customer_count
FROM staging.customers
GROUP BY region
HAVING COUNT(*) > 1000;



SELECT MAX(unit_price) AS highest_price
FROM staging.products;



SELECT AVG(unit_price) AS average_price
FROM staging.products;


SELECT *
FROM staging.products
ORDER BY unit_price DESC;



SELECT MIN(unit_price) AS minimum_price
FROM staging.products;



SELECT SUM(quantity) AS total_quantity
FROM staging.sales_details;



UPDATE staging.customers
SET segment = 'Premium'
WHERE customer_id = 1;


SELECT product_name, unit_price,
CASE
    WHEN unit_price >= 1000 THEN 'Expensive'
    WHEN unit_price >= 500 THEN 'Medium'
    ELSE 'Cheap'
END AS price_category
FROM staging.products;



SELECT *
FROM staging.customers
WHERE email IS NULL;



SELECT customer_id,
COALESCE(email, 'Not Available') AS email
FROM staging.customers;


SELECT region, segment, COUNT(*) AS customer_count
FROM staging.customers
GROUP BY region, segment;

SELECT LOWER(TRIM(email)) AS cleaned_email,
COUNT(*) AS duplicate_count
FROM staging.customers
WHERE email IS NOT NULL
GROUP BY LOWER(TRIM(email))
HAVING COUNT(*) > 1;



SELECT o.*
FROM staging.orders o
LEFT JOIN staging.stores s
ON o.store_id = s.store_id
WHERE o.store_id IS NOT NULL
AND s.store_id IS NULL;



SELECT *
FROM staging.sales_details
WHERE quantity <= 0;


 --Detect duplicate sales transactions
SELECT order_id, product_id, quantity, unit_price,
discount_pct, COUNT(*) AS duplicate_count
FROM staging.sales_details
GROUP BY order_id, product_id, quantity,
unit_price, discount_pct
HAVING COUNT(*) > 1;


--  invalid order dates
SELECT *
FROM staging.orders
WHERE order_date IS NULL
   OR order_date !~ '^\d{4}-\d{2}-\d{2}$'
   OR CASE
        WHEN order_date ~ '^\d{4}-\d{2}-\d{2}$'
        THEN NOT pg_input_is_valid(order_date, 'date')
        ELSE TRUE
      END;


