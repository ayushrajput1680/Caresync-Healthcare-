# MedFlow Lakehouse — Interview Prep Cheat Sheet

## 1. Your 60-Second Project Pitch
> "I built **MedFlow Lakehouse**, an end-to-end healthcare data engineering platform on **AWS S3 and Databricks** using the **Medallion Architecture (Bronze → Silver → Gold)** on Delta Lake.
> It processes multi-clinic operational data (`clinics`, `physicians`, `patients`, `encounters`, `claims`) across both initial and incremental batches.
> Raw CSVs land in S3 and are ingested into an immutable **Bronze** layer with batch-level idempotency and audit logging.
> The **Silver** layer uses pure **Databricks SQL** with `ROW_NUMBER()` deduplication and applies the right strategy per table—`FULL` overwrite for small dimensions, anti-join `APPEND` for immutable encounters, and `MERGE INTO` for upserts on patients and claims.
> The **Gold** layer builds three business KPI tables powering an interactive revenue and utilization dashboard, guarded by an automated **Data Quality** gate, unit/integration tests, **GitHub Actions CI**, and a **Databricks Asset Bundle**."

## 2. Top 8 Interviewer Questions & Strong Answers

1. **Why Medallion Architecture instead of transforming straight from CSV to Gold?**
   - Separates concerns: **Bronze** keeps raw data immutable for replay/debugging, **Silver** enforces deduplication/schema/upserts, and **Gold** optimizes for fast BI reads. If a business KPI formula changes, I only rebuild Gold—no re-ingestion from source.

2. **How do you make your pipeline idempotent (safe to retry)?**
   - In **Bronze**, `01_bronze_ingest.py` checks `WHERE _batch_name = '{batch_name}'` and skips duplicate batch replays.
   - In **Silver**, `02_silver_transform.py` deduplicates incoming rows with `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY updated_at DESC)` and uses `MERGE INTO` (for `patients`/`claims`) or `WHERE NOT EXISTS` (for `encounters`).
   - Verified automatically by `test_incremental_rerun_is_idempotent` in `tests/test_pipeline.py`.

3. **Why use `MERGE` for `patients` and `claims`, but `APPEND` for `encounters`?**
   - `patients` change attributes (city, payer) and `claims` change status (`SUBMITTED` → `PAID`), so we must upsert (`MERGE`).
   - `encounters` are immutable historical events—using `APPEND` with `WHERE NOT EXISTS` avoids unnecessary scan/rewrite overhead.

4. **Why Delta Lake over plain Parquet on S3?**
   - Delta Lake adds **ACID transactions**, **schema evolution** (`mergeSchema`), **`MERGE INTO` upserts**, **time travel**, and metadata-driven performance optimizations on top of S3 Parquet files.

5. **How do you monitor failures and data quality?**
   - Every Bronze and Silver run logs `run_id`, `layer`, `table_name`, `load_mode`, `rows_processed`, and `status` to `ops.pipeline_audit`.
   - `04_data_quality.py` runs fail-fast assertions (null/duplicate PKs, non-negative billing, non-empty Gold tables) and fails the Databricks Workflow if any check breaks.

6. **Why did you use SQL in Silver & Gold instead of only PySpark?**
   - Databricks' **Photon engine** executes SQL natively with high performance, and SQL is universally readable across data engineers, analysts, and reviewers for `ROW_NUMBER()`, `MERGE INTO`, and aggregations.

7. **How do you test a Databricks project without paying for cloud clusters on every commit?**
   - I built `local/run_local_pipeline.py` (SQLite mirror of the Medallion logic) and `tests/test_pipeline.py` (9 automated tests covering counts, `MERGE` updates, financial invariants, orphan keys, audit logging, and idempotency) wired into `.github/workflows/ci.yml`.

8. **What about real-time streaming / production scale?**
   - I included **Databricks Auto Loader (`cloudFiles`) + Structured Streaming** in `notebooks/05_streaming_bronze_autoloader.py` (supports both `availableNow=True` and continuous `processingTime="30 seconds"`) plus a local checkpointed simulator in `local/stream_simulator.py`. Next steps for enterprise scale: **Unity Catalog Row/Column Masking** for PII/PHI, **SCD Type 2** history on `patients`, and **Liquid Clustering** on `service_date` and `clinic_id`.
