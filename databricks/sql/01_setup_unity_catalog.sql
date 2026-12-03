-- ============================================================================
-- 01. UNITY CATALOG, SCHEMAS, LANDING VOLUME & OPERATIONAL TABLES
-- ============================================================================

CREATE CATALOG IF NOT EXISTS ecommerce_catalog;

CREATE SCHEMA IF NOT EXISTS ecommerce_catalog.bronze;
CREATE SCHEMA IF NOT EXISTS ecommerce_catalog.silver;
CREATE SCHEMA IF NOT EXISTS ecommerce_catalog.gold;
CREATE SCHEMA IF NOT EXISTS ecommerce_catalog.ops;

CREATE VOLUME IF NOT EXISTS ecommerce_catalog.bronze.landing;

-- Pipeline execution audit log (Bronze ingestion runs)
CREATE TABLE IF NOT EXISTS ecommerce_catalog.ops.pipeline_run_log (
    run_id STRING,
    entity STRING,
    status STRING,
    rows_read BIGINT,
    rows_written BIGINT,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP,
    error_message STRING
)
USING DELTA;

-- Silver invalid/orphan record quarantine
CREATE TABLE IF NOT EXISTS ecommerce_catalog.silver.quarantine_records (
    source_table STRING,
    reason STRING,
    raw_record STRING,
    run_id STRING,
    quarantined_at TIMESTAMP
)
USING DELTA;

-- Silver data quality & deduplication metrics
CREATE TABLE IF NOT EXISTS ecommerce_catalog.ops.dq_metrics (
    run_id STRING,
    source_table STRING,
    rows_read BIGINT,
    rows_valid BIGINT,
    rows_quarantined BIGINT,
    duplicates_removed BIGINT,
    processed_at TIMESTAMP
)
USING DELTA;
