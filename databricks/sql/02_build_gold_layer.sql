-- ============================================================================
-- 02. GOLD LAYER - STAR SCHEMA DIMENSIONS, FACT TABLE & ANALYTICS MARTS
-- ============================================================================

-- 1. Date Dimension
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.dim_date (
    date_key INT,
    date DATE,
    year INT,
    quarter INT,
    month INT,
    week INT,
    day_of_week INT,
    is_weekend BOOLEAN
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.dim_date
SELECT
    CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
    d AS date,
    year(d) AS year,
    quarter(d) AS quarter,
    month(d) AS month,
    weekofyear(d) AS week,
    dayofweek(d) AS day_of_week,
    dayofweek(d) IN (1, 7) AS is_weekend
FROM (
    SELECT explode(
        sequence(
            (SELECT MIN(CAST(order_purchase_timestamp AS DATE))
             FROM ecommerce_catalog.silver.silver_orders),
            (SELECT MAX(CAST(order_purchase_timestamp AS DATE))
             FROM ecommerce_catalog.silver.silver_orders),
            INTERVAL 1 DAY
        )
    ) AS d
);

-- 2. Customer Dimension
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.dim_customers (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY,
    customer_unique_id STRING,
    customer_city STRING,
    customer_state STRING,
    first_seen_date DATE,
    last_seen_date DATE
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.dim_customers (
    customer_unique_id,
    customer_city,
    customer_state,
    first_seen_date,
    last_seen_date
)
WITH customer_orders AS (
    SELECT
        o.customer_id,
        c.customer_unique_id,
        c.customer_city,
        c.customer_state,
        CAST(o.order_purchase_timestamp AS DATE) AS order_date
    FROM ecommerce_catalog.silver.silver_orders o
    INNER JOIN ecommerce_catalog.silver.silver_customers c
        ON o.customer_id = c.customer_id
),
latest_customer AS (
    SELECT
        customer_unique_id,
        customer_city,
        customer_state,
        ROW_NUMBER() OVER (
            PARTITION BY customer_unique_id
            ORDER BY order_date DESC
        ) AS rn
    FROM customer_orders
),
customer_dates AS (
    SELECT
        customer_unique_id,
        MIN(order_date) AS first_seen_date,
        MAX(order_date) AS last_seen_date
    FROM customer_orders
    GROUP BY customer_unique_id
)
SELECT
    d.customer_unique_id,
    l.customer_city,
    l.customer_state,
    d.first_seen_date,
    d.last_seen_date
FROM customer_dates d
INNER JOIN latest_customer l
    ON d.customer_unique_id = l.customer_unique_id
WHERE l.rn = 1;

-- 3. Product Dimension
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.dim_products (
    product_key BIGINT GENERATED ALWAYS AS IDENTITY,
    product_id STRING,
    product_category_name STRING,
    product_weight_g DECIMAL(10,2),
    product_length_cm DECIMAL(10,2),
    product_height_cm DECIMAL(10,2),
    product_width_cm DECIMAL(10,2)
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.dim_products (
    product_id,
    product_category_name,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm
)
SELECT
    product_id,
    product_category_name,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm
FROM ecommerce_catalog.silver.silver_products;

-- 4. Fact Order Sales (grain: order_id, order_item_id)
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.fact_order_sales (
    order_id STRING,
    order_item_id INT,
    customer_key BIGINT,
    product_key BIGINT,
    date_key INT,
    price DECIMAL(10,2),
    freight_value DECIMAL(10,2),
    item_revenue DECIMAL(10,2),
    order_payment_value DECIMAL(12,2),
    payment_installments INT,
    primary_payment_type STRING,
    delivery_lag_days INT,
    delivery_delay_days INT
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.fact_order_sales (
    order_id,
    order_item_id,
    customer_key,
    product_key,
    date_key,
    price,
    freight_value,
    item_revenue,
    order_payment_value,
    payment_installments,
    primary_payment_type,
    delivery_lag_days,
    delivery_delay_days
)
WITH payment_agg AS (
    SELECT
        order_id,
        SUM(payment_value) AS order_payment_value,
        MAX(payment_installments) AS payment_installments,
        MIN_BY(payment_type, payment_sequential) AS primary_payment_type
    FROM ecommerce_catalog.silver.silver_payments
    GROUP BY order_id
),
order_items AS (
    SELECT
        order_id,
        order_item_id,
        product_id,
        price,
        freight_value
    FROM ecommerce_catalog.silver.silver_order_items
),
item_counts AS (
    SELECT
        order_id,
        COUNT(*) AS item_count
    FROM order_items
    GROUP BY order_id
),
order_customer AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.order_status,
        o.order_purchase_timestamp,
        o.order_delivered_customer_date,
        o.order_estimated_delivery_date,
        o.is_cancelled,
        o.is_delivered,
        c.customer_unique_id
    FROM ecommerce_catalog.silver.silver_orders o
    INNER JOIN ecommerce_catalog.silver.silver_customers c
        ON o.customer_id = c.customer_id
)
SELECT
    oi.order_id,
    oi.order_item_id,
    dc.customer_key,
    dp.product_key,
    CAST(
        date_format(
            CAST(oc.order_purchase_timestamp AS DATE),
            'yyyyMMdd'
        ) AS INT
    ) AS date_key,
    oi.price,
    oi.freight_value,
    CASE
        WHEN oc.is_cancelled THEN CAST(0 AS DECIMAL(10,2))
        ELSE oi.price
    END AS item_revenue,
    CAST(
        COALESCE(pa.order_payment_value, CAST(0 AS DECIMAL(12,2)))
        / ic.item_count
        AS DECIMAL(12,2)
    ) AS order_payment_value,
    pa.payment_installments,
    pa.primary_payment_type,
    CASE
        WHEN oc.is_delivered
             AND oc.order_delivered_customer_date IS NOT NULL
        THEN DATEDIFF(
            CAST(oc.order_delivered_customer_date AS DATE),
            CAST(oc.order_purchase_timestamp AS DATE)
        )
        ELSE NULL
    END AS delivery_lag_days,
    CASE
        WHEN oc.is_delivered
             AND oc.order_delivered_customer_date IS NOT NULL
             AND oc.order_estimated_delivery_date IS NOT NULL
        THEN DATEDIFF(
            CAST(oc.order_delivered_customer_date AS DATE),
            CAST(oc.order_estimated_delivery_date AS DATE)
        )
        ELSE NULL
    END AS delivery_delay_days
FROM order_items oi
INNER JOIN order_customer oc
    ON oi.order_id = oc.order_id
INNER JOIN ecommerce_catalog.gold.dim_customers dc
    ON oc.customer_unique_id = dc.customer_unique_id
INNER JOIN ecommerce_catalog.gold.dim_products dp
    ON oi.product_id = dp.product_id
LEFT JOIN payment_agg pa
    ON oi.order_id = pa.order_id
INNER JOIN item_counts ic
    ON oi.order_id = ic.order_id;

-- 5. Daily Sales Summary Mart
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.gold_daily_sales_summary (
    date DATE,
    total_revenue DECIMAL(14,2),
    order_count BIGINT,
    average_order_value DECIMAL(14,2)
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.gold_daily_sales_summary (
    date,
    total_revenue,
    order_count,
    average_order_value
)
SELECT
    d.date,
    CAST(SUM(f.item_revenue) AS DECIMAL(14,2)) AS total_revenue,
    COUNT(DISTINCT f.order_id) AS order_count,
    CAST(
        SUM(f.item_revenue) / COUNT(DISTINCT f.order_id)
        AS DECIMAL(14,2)
    ) AS average_order_value
FROM ecommerce_catalog.gold.fact_order_sales f
INNER JOIN ecommerce_catalog.gold.dim_date d
    ON f.date_key = d.date_key
INNER JOIN ecommerce_catalog.silver.silver_orders o
    ON f.order_id = o.order_id
WHERE o.is_cancelled = false
GROUP BY d.date
ORDER BY d.date;

-- 6. Category Performance Mart
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.gold_category_performance (
    product_category_name STRING,
    units BIGINT,
    revenue DECIMAL(14,2),
    average_freight DECIMAL(14,2),
    category_rank INT
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.gold_category_performance (
    product_category_name,
    units,
    revenue,
    average_freight,
    category_rank
)
WITH category_sales AS (
    SELECT
        COALESCE(dp.product_category_name, 'unknown') AS product_category_name,
        COUNT(*) AS units,
        CAST(SUM(f.item_revenue) AS DECIMAL(14,2)) AS revenue,
        CAST(AVG(f.freight_value) AS DECIMAL(14,2)) AS average_freight
    FROM ecommerce_catalog.gold.fact_order_sales f
    INNER JOIN ecommerce_catalog.gold.dim_products dp
        ON f.product_key = dp.product_key
    GROUP BY COALESCE(dp.product_category_name, 'unknown')
)
SELECT
    product_category_name,
    units,
    revenue,
    average_freight,
    RANK() OVER (ORDER BY revenue DESC) AS category_rank
FROM category_sales;

-- 7. Customer Retention Mart
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.gold_customer_retention (
    customer_unique_id STRING,
    first_order_date DATE,
    order_count BIGINT,
    repeat_customer_flag BOOLEAN,
    repeat_months BIGINT
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.gold_customer_retention (
    customer_unique_id,
    first_order_date,
    order_count,
    repeat_customer_flag,
    repeat_months
)
WITH customer_orders AS (
    SELECT
        c.customer_unique_id,
        o.order_id,
        CAST(o.order_purchase_timestamp AS DATE) AS order_date
    FROM ecommerce_catalog.silver.silver_orders o
    INNER JOIN ecommerce_catalog.silver.silver_customers c
        ON o.customer_id = c.customer_id
    WHERE o.is_cancelled = false
),
customer_summary AS (
    SELECT
        customer_unique_id,
        MIN(order_date) AS first_order_date,
        COUNT(DISTINCT order_id) AS order_count,
        COUNT(DISTINCT DATE_TRUNC('month', order_date)) AS repeat_months
    FROM customer_orders
    GROUP BY customer_unique_id
)
SELECT
    customer_unique_id,
    first_order_date,
    order_count,
    order_count > 1 AS repeat_customer_flag,
    repeat_months
FROM customer_summary;

-- 8. Delivery Efficiency Mart
CREATE TABLE IF NOT EXISTS ecommerce_catalog.gold.gold_delivery_efficiency (
    customer_state STRING,
    order_month DATE,
    average_delivery_lag_days DECIMAL(10,2),
    on_time_percentage DECIMAL(10,2)
)
USING DELTA;

INSERT INTO ecommerce_catalog.gold.gold_delivery_efficiency
SELECT
    c.customer_state,
    DATE_TRUNC('month', o.order_purchase_timestamp)::DATE AS order_month,
    ROUND(
        AVG(
            DATEDIFF(
                o.order_delivered_customer_date,
                o.order_purchase_timestamp
            )
        ) FILTER (
            WHERE o.is_delivered = true
              AND o.order_delivered_customer_date IS NOT NULL
        ),
        2
    ) AS average_delivery_lag_days,
    ROUND(
        100.0 * AVG(
            CASE
                WHEN o.is_delivered = true
                 AND o.order_delivered_customer_date IS NOT NULL
                 AND o.order_estimated_delivery_date IS NOT NULL
                 AND o.order_delivered_customer_date <= o.order_estimated_delivery_date
                THEN 1.0
                WHEN o.is_delivered = true
                 AND o.order_delivered_customer_date IS NOT NULL
                 AND o.order_estimated_delivery_date IS NOT NULL
                THEN 0.0
            END
        ),
        2
    ) AS on_time_percentage
FROM ecommerce_catalog.silver.silver_orders o
JOIN ecommerce_catalog.silver.silver_customers c
    ON o.customer_id = c.customer_id
GROUP BY
    c.customer_state,
    DATE_TRUNC('month', o.order_purchase_timestamp)::DATE;
