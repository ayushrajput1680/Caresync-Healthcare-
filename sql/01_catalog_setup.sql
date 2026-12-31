-- MedFlow Lakehouse — Unity Catalog Setup (AWS + Databricks)
CREATE CATALOG IF NOT EXISTS medflow;
USE CATALOG medflow;

CREATE SCHEMA IF NOT EXISTS raw    COMMENT 'Landing volume backed by Amazon S3';
CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw immutable ingested Delta tables';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Cleaned, deduplicated, merged Delta tables';
CREATE SCHEMA IF NOT EXISTS gold   COMMENT 'Business-ready KPI and reporting Delta tables';
CREATE SCHEMA IF NOT EXISTS ops    COMMENT 'Pipeline metadata and run audit logs';

CREATE TABLE IF NOT EXISTS ops.pipeline_audit (
    run_id          STRING,
    layer           STRING,
    table_name      STRING,
    load_mode       STRING,
    rows_processed  BIGINT,
    status          STRING,
    executed_at     TIMESTAMP
) USING DELTA;
