-- ============================================================================
-- 05. UNITY CATALOG PERMISSIONS FOR EXTERNAL-USER EMBEDDING SERVICE PRINCIPAL
-- Service Principal: ecommerce-dashboard-public (3744775d-96b5-41b4-8cf4-bec2335876ed)
-- ============================================================================

GRANT USE CATALOG ON CATALOG ecommerce_catalog TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT USE SCHEMA ON SCHEMA ecommerce_catalog.gold TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;

GRANT SELECT ON TABLE ecommerce_catalog.gold.dim_customers TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT SELECT ON TABLE ecommerce_catalog.gold.dim_date TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT SELECT ON TABLE ecommerce_catalog.gold.dim_products TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT SELECT ON TABLE ecommerce_catalog.gold.fact_order_sales TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT SELECT ON TABLE ecommerce_catalog.gold.gold_daily_sales_summary TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT SELECT ON TABLE ecommerce_catalog.gold.gold_category_performance TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT SELECT ON TABLE ecommerce_catalog.gold.gold_customer_retention TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;
GRANT SELECT ON TABLE ecommerce_catalog.gold.gold_delivery_efficiency TO `3744775d-96b5-41b4-8cf4-bec2335876ed`;

-- Verify grants
SHOW GRANTS `3744775d-96b5-41b4-8cf4-bec2335876ed` ON SCHEMA ecommerce_catalog.gold;
