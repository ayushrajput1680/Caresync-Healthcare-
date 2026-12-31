# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Ingestion (Amazon S3 → Delta Lake)
# MAGIC Ingests raw CSV feeds from Amazon S3 into immutable Bronze Delta tables with:
# MAGIC - Ingestion audit columns (`_batch_name`, `_source_file`, `_ingested_at`)
# MAGIC - **Batch-level idempotency**: skips re-ingesting a batch that is already loaded
# MAGIC - **Observability**: logs row counts and status to `ops.pipeline_audit`

# COMMAND ----------

dbutils.widgets.text("catalog_name", "medflow")
dbutils.widgets.text("s3_source_root", "s3://yt-data-pipeline-bronze-ap/medflow/raw")
dbutils.widgets.text("batch_name", "initial")

# COMMAND ----------

import uuid
from pyspark.sql import functions as F

catalog_name   = dbutils.widgets.get("catalog_name").strip()
s3_source_root = dbutils.widgets.get("s3_source_root").strip().rstrip("/")
batch_name     = dbutils.widgets.get("batch_name").strip()
run_id         = f"dbr-bronze-{uuid.uuid4().hex[:8]}"

TABLES = ["clinics", "physicians", "patients", "encounters", "claims"]
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.ops")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog_name}.ops.pipeline_audit (
        run_id         STRING,
        layer          STRING,
        table_name     STRING,
        load_mode      STRING,
        rows_processed BIGINT,
        status         STRING,
        executed_at    TIMESTAMP
    ) USING DELTA
""")

def log_audit(table_name: str, rows: int, status: str) -> None:
    spark.sql(f"""
        INSERT INTO {catalog_name}.ops.pipeline_audit
        VALUES ('{run_id}', 'BRONZE', '{table_name}', 'APPEND', {rows}, '{status}', current_timestamp())
    """)

for tbl in TABLES:
    target = f"{catalog_name}.bronze.{tbl}"
    src_path = f"{s3_source_root}/{batch_name}/{tbl}.csv"

    # Idempotency guard: skip if this exact batch was already ingested
    if spark.catalog.tableExists(target):
        already_loaded = spark.sql(
            f"SELECT COUNT(*) AS c FROM {target} WHERE _batch_name = '{batch_name}'"
        ).collect()[0]["c"]
        if already_loaded > 0:
            print(f"[SKIP] {tbl}: batch '{batch_name}' already ingested ({already_loaded:,} rows).")
            log_audit(tbl, 0, "SKIPPED_DUPLICATE_BATCH")
            continue

    try:
        df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(src_path)
        )
        out_df = (
            df.withColumn("_batch_name", F.lit(batch_name))
              .withColumn("_source_file", F.lit(src_path))
              .withColumn("_ingested_at", F.current_timestamp())
        )
        row_count = out_df.count()
    except Exception:
        print(f"[SKIP] {tbl}: {src_path} not present in batch '{batch_name}'.")
        log_audit(tbl, 0, "SKIPPED_MISSING_FILE")
        continue

    out_df.write.mode("append").option("mergeSchema", "true").saveAsTable(target)
    log_audit(tbl, row_count, "SUCCESS")
    print(f"[OK] {tbl}: appended {row_count:,} rows -> {target}")
