-- ============================================================================
-- 03. DATA QUALITY, REFERENTIAL INTEGRITY & REVENUE RECONCILIATION CHECKS
-- ============================================================================

-- 1. Silver natural-key duplicate checks
SELECT
    'silver_orders' AS table_name,
    COUNT(*) - COUNT(DISTINCT order_id) AS duplicate_count
FROM ecommerce_catalog.silver.silver_orders
UNION ALL
SELECT
    'silver_order_items',
    COUNT(*) - COUNT(DISTINCT CONCAT(order_id, '|', CAST(order_item_id AS STRING)))
FROM ecommerce_catalog.silver.silver_order_items
UNION ALL
SELECT
    'silver_customers',
    COUNT(*) - COUNT(DISTINCT customer_id)
FROM ecommerce_catalog.silver.silver_customers
UNION ALL
SELECT
    'silver_payments',
    COUNT(*) - COUNT(DISTINCT CONCAT(order_id, '|', CAST(payment_sequential AS STRING)))
FROM ecommerce_catalog.silver.silver_payments
UNION ALL
SELECT
    'silver_products',
    COUNT(*) - COUNT(DISTINCT product_id)
FROM ecommerce_catalog.silver.silver_products;

-- 2. Silver referential integrity checks
SELECT
    'order_items_without_orders' AS validation,
    COUNT(*) AS invalid_count
FROM ecommerce_catalog.silver.silver_order_items oi
LEFT ANTI JOIN ecommerce_catalog.silver.silver_orders o
    ON oi.order_id = o.order_id
UNION ALL
SELECT
    'orders_without_customers',
    COUNT(*)
FROM ecommerce_catalog.silver.silver_orders o
LEFT ANTI JOIN ecommerce_catalog.silver.silver_customers c
    ON o.customer_id = c.customer_id
UNION ALL
SELECT
    'payments_without_orders',
    COUNT(*)
FROM ecommerce_catalog.silver.silver_payments p
LEFT ANTI JOIN ecommerce_catalog.silver.silver_orders o
    ON p.order_id = o.order_id
UNION ALL
SELECT
    'order_items_without_products',
    COUNT(*)
FROM ecommerce_catalog.silver.silver_order_items oi
LEFT ANTI JOIN ecommerce_catalog.silver.silver_products p
    ON oi.product_id = p.product_id;

-- 3. Gold fact-to-dimension orphan key checks
SELECT 'customer_key' AS check_name, COUNT(*) AS orphan_rows
FROM ecommerce_catalog.gold.fact_order_sales f
LEFT JOIN ecommerce_catalog.gold.dim_customers c
    ON f.customer_key = c.customer_key
WHERE c.customer_key IS NULL
UNION ALL
SELECT 'product_key', COUNT(*)
FROM ecommerce_catalog.gold.fact_order_sales f
LEFT JOIN ecommerce_catalog.gold.dim_products p
    ON f.product_key = p.product_key
WHERE p.product_key IS NULL
UNION ALL
SELECT 'date_key', COUNT(*)
FROM ecommerce_catalog.gold.fact_order_sales f
LEFT JOIN ecommerce_catalog.gold.dim_date d
    ON f.date_key = d.date_key
WHERE d.date_key IS NULL;

-- 4. Cross-layer revenue reconciliation (Fact vs Daily Sales vs Category Mart)
SELECT
    'Fact Revenue' AS source,
    ROUND(SUM(item_revenue), 2) AS revenue
FROM ecommerce_catalog.gold.fact_order_sales
UNION ALL
SELECT
    'Daily Sales Revenue',
    ROUND(SUM(total_revenue), 2)
FROM ecommerce_catalog.gold.gold_daily_sales_summary
UNION ALL
SELECT
    'Category Revenue',
    ROUND(SUM(revenue), 2)
FROM ecommerce_catalog.gold.gold_category_performance;

-- 5. Gold table row-count summary
SELECT
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.dim_date) AS dim_date_rows,
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.dim_customers) AS dim_customers_rows,
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.dim_products) AS dim_products_rows,
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.fact_order_sales) AS fact_order_sales_rows,
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.gold_daily_sales_summary) AS daily_sales_rows,
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.gold_category_performance) AS category_performance_rows,
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.gold_customer_retention) AS customer_retention_rows,
    (SELECT COUNT(*) FROM ecommerce_catalog.gold.gold_delivery_efficiency) AS delivery_efficiency_rows;
