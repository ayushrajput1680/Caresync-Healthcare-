# MedFlow Lakehouse — AWS & Databricks Data Engineering Platform

An end-to-end healthcare data engineering project implementing the **Medallion Architecture (Bronze → Silver → Gold)** on **AWS S3**, **Databricks Unity Catalog**, and **Delta Lake**—complete with synthetic data generation, incremental `MERGE` upserts, automated data quality checks, CI/CD, unit tests, and a zero-dependency local runner.

## Tech Stack

| Layer | Technology |
|---|---|
| **Cloud Storage** | Amazon S3 (`ap-south-1`) |
| **Lakehouse & Compute** | Databricks (PySpark, Delta Lake, Unity Catalog) |
| **Orchestration & IaC** | Databricks Asset Bundles (`databricks.yml`) |
| **Data Quality** | Custom PySpark/SQL assertions (`04_data_quality.py`) |
| **Analytics / Serving** | Databricks SQL KPI queries (`sql/02_gold_analytics.sql`) |
| **CI/CD & Testing** | GitHub Actions (`.github/workflows/ci.yml`), Python `unittest` |
| **Local Execution** | Python stdlib + SQLite (`local/run_local_pipeline.py`) |

## Architecture

```text
Synthetic CSV Batches (initial & incremental)
  clinics · physicians · patients · encounters · claims
                         │
                         ▼
               Amazon S3 Raw Zone
     s3://<bucket>/medflow/raw/{initial,incremental}/
                         │
                         ▼
        [Bronze] 01_bronze_ingest.py
     Immutable raw ingestion + _batch_name, _source_file, _ingested_at
                         │
                         ▼
        [Silver] 02_silver_transform.py
     Batch deduplication + FULL / APPEND / Delta MERGE
                         │
                         ▼
        [Gold]   03_gold_models.py
     clinic_revenue_daily · patient_encounter_summary · physician_utilization
                         │
                         ▼
        [DQ]     04_data_quality.py
     Null PK, duplicate PK, non-negative billing, non-empty checks
                         │
                         ▼
        Databricks SQL KPI Queries (sql/02_gold_analytics.sql)
```

## Project Structure

```text
medflow_lakehouse/
├── .github/
│   └── workflows/
│       └── ci.yml                   # GitHub Actions CI: syntax, E2E smoke test, unit tests
├── data/
│   ├── initial/                     # Initial full-load CSV batch (5 tables)
│   └── incremental/                 # Incremental delta CSV batch (patients, encounters, claims)
├── data_generator/
│   └── generate_sample_data.py      # Reproducible synthetic healthcare data generator
├── local/
│   └── run_local_pipeline.py        # Zero-dependency local SQLite E2E runner
├── notebooks/
│   ├── 01_bronze_ingest.py          # S3 -> Bronze Delta ingestion with audit metadata
│   ├── 02_silver_transform.py       # Pure Databricks SQL: ROW_NUMBER dedup + MERGE/APPEND/FULL
│   ├── 03_gold_models.py            # Curated Gold analytical models (Databricks SQL)
│   └── 04_data_quality.py           # Automated data quality gate (SQL assertions)
├── sql/
│   ├── 01_catalog_setup.sql         # Unity Catalog schemas & ops.pipeline_audit DDL
│   └── 02_gold_analytics.sql        # Ready-to-run KPI & BI queries
├── tests/
│   └── test_pipeline.py             # Automated unit & integration tests (unittest)
├── .gitignore
├── databricks.yml                   # Databricks Asset Bundle (job definition + targets)
└── README.md
```

## Data Model & Load Strategies

| Table | Role | Load Strategy | Primary Key / Ordering |
|---|---|---|---|
| `clinics` | Dimension | `FULL` | `clinic_id` |
| `physicians` | Dimension | `FULL` | `physician_id` |
| `patients` | Dimension | `MERGE` (upsert) | `patient_id` / `updated_at` |
| `encounters` | Fact | `APPEND` (anti-join dedup) | `encounter_id` / `encounter_ts` |
| `claims` | Fact | `MERGE` (upsert) | `claim_id` / `updated_at` |

### Gold Layer Tables
- **`gold.clinic_revenue_daily`** — daily encounter volume, unique patients, billed vs. paid revenue, and outstanding balance per clinic.
- **`gold.patient_encounter_summary`** — patient-level visit count, last visit date, lifetime billed/paid amounts, and unpaid balance.
- **`gold.physician_utilization`** — encounters, unique patients, and average visit duration per physician and specialty.

## Quick Start (Local — Zero Extra Installs)

```powershell
cd medflow_lakehouse

# 1. Generate synthetic initial and incremental CSV batches
python data_generator/generate_sample_data.py --batch initial
python data_generator/generate_sample_data.py --batch incremental

# 2. Run the full Medallion pipeline locally (Bronze -> Silver -> Gold -> DQ)
python local/run_local_pipeline.py --batch initial
python local/run_local_pipeline.py --batch incremental

# 3. Run automated tests
python -m unittest discover -s tests -v
```

### Expected Verified Counts (after `initial` + `incremental`)
- **Silver**: `clinics` `20` · `physicians` `100` · `patients` `1,003` · `encounters` `3,120` · `claims` `3,120`
- **Gold**: `clinic_revenue_daily` `367` · `patient_encounter_summary` `1,003` · `physician_utilization` `100`
- **Data Quality**: `5 / 5 PASS`
- **Unit Tests**: `5 / 5 OK`

## Deploy to AWS + Databricks

1. Upload `data/initial/` and `data/incremental/` to Amazon S3:
   ```powershell
   aws s3 sync data s3://<your-bucket>/medflow/raw --exclude "*" --include "*.csv"
   ```
2. Run `sql/01_catalog_setup.sql` in the Databricks **SQL Editor**.
3. Set your Databricks workspace URL and S3 bucket in `databricks.yml`.
4. Authenticate and deploy the Databricks Asset Bundle:
   ```powershell
   databricks auth login --host https://<your-workspace>.cloud.databricks.com
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   ```
5. Query the curated Gold tables using `sql/02_gold_analytics.sql`.

## Key Design Decisions
- **Immutable Bronze + Audit Columns**: Keeps raw ingested data untouched with `_batch_name`, `_source_file`, and `_ingested_at` for replayability and debugging.
- **Idempotent Silver Writes**: Within-batch deduplication (`ROW_NUMBER`) before `MERGE` / left-anti `APPEND` prevents duplicate rows on job retries.
- **Fail-Fast Data Quality Gate**: Pipeline fails automatically if primary keys are null/duplicated or billing amounts are negative.
- **Local Parity**: `local/run_local_pipeline.py` mirrors the Databricks Medallion logic locally so CI/CD and developers can verify changes without cloud compute costs.
