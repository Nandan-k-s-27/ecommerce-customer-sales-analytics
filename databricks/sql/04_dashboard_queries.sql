-- ============================================================================
-- 04. DATABRICKS AI/BI DASHBOARD QUERIES (KPIs & VISUALS)
-- ============================================================================

-- Executive Overview: All 6 KPIs
SELECT
    (SELECT ROUND(SUM(total_revenue), 2)
     FROM ecommerce_catalog.gold.gold_daily_sales_summary) AS total_revenue,
    (SELECT SUM(order_count)
     FROM ecommerce_catalog.gold.gold_daily_sales_summary) AS total_orders,
    (SELECT COUNT(*)
     FROM ecommerce_catalog.gold.gold_customer_retention) AS total_customers,
    (SELECT ROUND(SUM(total_revenue) / SUM(order_count), 2)
     FROM ecommerce_catalog.gold.gold_daily_sales_summary) AS average_order_value,
    (SELECT SUM(units)
     FROM ecommerce_catalog.gold.gold_category_performance) AS total_units_sold,
    (SELECT ROUND(
        100.0 *
        COUNT(DISTINCT CASE
            WHEN delivery_delay_days IS NOT NULL AND delivery_delay_days <= 0
            THEN order_id
        END) /
        COUNT(DISTINCT CASE
            WHEN delivery_delay_days IS NOT NULL
            THEN order_id
        END),
        2
     )
     FROM ecommerce_catalog.gold.fact_order_sales) AS on_time_delivery_percentage;

-- Sales Performance: Revenue, Orders & AOV Trends
SELECT date, total_revenue, order_count, average_order_value
FROM ecommerce_catalog.gold.gold_daily_sales_summary
ORDER BY date;

-- Product & Category: Revenue, Units & Average Freight
SELECT product_category_name, revenue, units, average_freight, category_rank
FROM ecommerce_catalog.gold.gold_category_performance
ORDER BY revenue DESC;

-- Customer Analytics: Retention Split & Order Frequency Distribution
SELECT repeat_customer_flag, COUNT(*) AS customer_count
FROM ecommerce_catalog.gold.gold_customer_retention
GROUP BY repeat_customer_flag
ORDER BY repeat_customer_flag;

SELECT order_count, COUNT(*) AS customer_count
FROM ecommerce_catalog.gold.gold_customer_retention
GROUP BY order_count
ORDER BY order_count;

-- Delivery Performance: State-wise & Monthly Trends
SELECT
    customer_state,
    ROUND(AVG(on_time_percentage), 2) AS on_time_percentage,
    ROUND(AVG(average_delivery_lag_days), 2) AS average_delivery_lag_days
FROM ecommerce_catalog.gold.gold_delivery_efficiency
WHERE on_time_percentage IS NOT NULL
GROUP BY customer_state
ORDER BY on_time_percentage DESC;

SELECT
    order_month,
    ROUND(AVG(average_delivery_lag_days), 2) AS average_delivery_lag_days,
    ROUND(AVG(on_time_percentage), 2) AS on_time_percentage
FROM ecommerce_catalog.gold.gold_delivery_efficiency
WHERE average_delivery_lag_days IS NOT NULL
   OR on_time_percentage IS NOT NULL
GROUP BY order_month
ORDER BY order_month;
