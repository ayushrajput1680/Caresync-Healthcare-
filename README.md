# MedFlow Lakehouse

End-to-end **hybrid Batch + Streaming** healthcare data engineering platform built on **AWS S3**, **Databricks Unity Catalog**, **Delta Lake**, **Auto Loader (Structured Streaming)**, and **Databricks SQL** using the **Medallion Architecture (Bronze → Silver → Gold)** — complete with batch-level idempotency, end-to-end audit logging, fail-fast data quality checks, automated tests, GitHub Actions CI, and a local SQLite execution mode.

---

## Problem Statement

A multi-clinic healthcare network generates operational data across five related entities — `clinics`, `physicians`, `patients`, `encounters`, and `claims` — delivered in both full snapshots and incremental updates. Attributes change over time (patients relocate or switch payers; claims transition from `SUBMITTED` to `PAID`). Querying raw CSV files directly causes duplicates, inconsistent billing totals, slow analytical reads, and zero auditability.

## Objectives

- Build a **reproducible, idempotent** Bronze → Silver → Gold pipeline that safely handles retries.
- Match each table to its **correct incremental load strategy** (`FULL`, anti-join `APPEND`, or `MERGE INTO`).
- Track every stage's execution and row counts in a central **audit table** (`ops.pipeline_audit`).
- Enforce **fail-fast data quality** before analytics consume Gold tables.
- Support **zero-cost local verification** and CI/CD without requiring a live cluster on every commit.

## Key Features

- **Medallion Architecture on Delta Lake** (`raw` → `bronze` → `silver` → `gold` + `ops`).
- **Pure Databricks SQL Silver & Gold transformations** (`ROW_NUMBER()` deduplication, `MERGE INTO`, `WHERE NOT EXISTS`).
- **Batch-level idempotency** in Bronze (`_batch_name` guard prevents duplicate replays).
- **End-to-end observability** (`ops.pipeline_audit` logs Bronze, Silver, Gold, and DQ checks).
- **Automated testing**: 9 unit/integration tests covering counts, `MERGE` accuracy, financial invariants (`paid <= billed`), referential integrity, audit logging, and idempotent reruns.
- **Infrastructure as Code**: Databricks Asset Bundle (`databricks.yml`) for repeatable deployments.
- **Interactive Gold Analytics Dashboard**: standalone HTML report generated from live curated KPIs.

## Tech Stack

| Layer | Technologies |
|---|---|
| **Storage** | Amazon S3, Databricks Unity Catalog Managed Volumes |
| **Lakehouse & Engine** | Databricks Serverless (Spark Connect), Delta Lake, Databricks SQL |
| **Orchestration & IaC** | Databricks Jobs / Asset Bundles (`databricks.yml`) |
| **Testing & CI/CD** | Python `unittest`, GitHub Actions (`.github/workflows/ci.yml`) |
| **Local Parity** | Python standard library, SQLite (`local/run_local_pipeline.py`) |
| **Visualization** | Standalone HTML + Chart.js (`local/build_dashboard.py`) |

---

## System Architecture

```mermaid
flowchart LR
    A["Synthetic CSV Batches\n(initial & incremental)"] --> B["Amazon S3 / UC Volume\nraw zone"]
    B --> C["01_bronze_ingest.py\nImmutable Delta + Idempotency"]
    C --> D["02_silver_transform.py\nDatabricks SQL: FULL / APPEND / MERGE"]
    D --> E["03_gold_models.py\nclinic_revenue_daily\npatient_encounter_summary\nphysician_utilization"]
    E --> F["04_data_quality.py\nFail-Fast SQL Assertions"]
    F --> G["Databricks SQL Analytics &\nInteractive HTML Dashboard"]

    C -.-> H[("ops.pipeline_audit")]
    D -.-> H
    E -.-> H
    F -.-> H
```

## Data Model & Load Strategies

| Table | Type | Load Mode | Key / Dedup Ordering | Purpose |
|---|---|---|---|---|
| `clinics` | Dimension | `FULL` | `clinic_id` | Clinic master metadata |
| `physicians` | Dimension | `FULL` | `physician_id` | Physician roster & specialty |
| `patients` | Dimension | `MERGE` | `patient_id` / `updated_at` | Demographics & payer (mutable) |
| `encounters` | Fact | `APPEND` | `encounter_id` / `encounter_ts` | Clinical visits (immutable) |
| `claims` | Fact | `MERGE` | `claim_id` / `updated_at` | Billing & claim status (mutable) |

### Gold Analytical Tables
- **`gold.clinic_revenue_daily`** — daily encounter count, unique patients, total billed, total paid, and outstanding balance per clinic.
- **`gold.patient_encounter_summary`** — visit count, last visit date, lifetime billed/paid amounts, and unpaid balance per patient.
- **`gold.physician_utilization`** — encounters, unique patients, and average visit duration per physician and specialty.

---

## Project Directory Structure

```text
medflow_lakehouse/
├── .github/workflows/ci.yml         # CI: syntax check, E2E smoke test, unit tests
├── data/
│   ├── initial/                     # Initial full-load CSV batch (5 tables)
│   └── incremental/                 # Delta CSV batch (patients, encounters, claims)
├── data_generator/
│   └── generate_sample_data.py      # Reproducible synthetic healthcare data generator
├── local/
│   ├── run_local_pipeline.py        # Zero-dependency SQLite Medallion runner
│   ├── stream_simulator.py          # Live micro-batch streaming simulator + checkpoints
│   ├── build_dashboard.py           # Generates interactive Gold HTML dashboard
│   └── medflow_dashboard.html       # Rendered dashboard preview (Chart.js)
├── notebooks/
│   ├── 01_bronze_ingest.py          # Raw -> Bronze (idempotent + audit logging)
│   ├── 02_silver_transform.py       # Pure SQL dedup + FULL / APPEND / MERGE
│   ├── 03_gold_models.py            # Curated Gold KPI tables + audit logging
│   ├── 04_data_quality.py           # Fail-fast SQL assertions + audit logging
│   └── 05_streaming_bronze_autoloader.py # Auto Loader (cloudFiles) Structured Streaming
├── sql/
│   ├── 01_catalog_setup.sql         # Unity Catalog schemas & ops.pipeline_audit DDL
│   └── 02_gold_analytics.sql        # Ready-to-run BI & KPI queries
├── tests/
│   └── test_pipeline.py             # 9 unit & integration tests (unittest)
├── .env.example                     # Sample configuration template (no secrets)
├── .gitignore                       # Excludes DBs, cache, .env, .databricks state
├── databricks.yml                   # Databricks Asset Bundle (4-task E2E job)
├── INTERVIEW_GUIDE.md               # Architecture pitch & Q&A notes
├── run_all.ps1                      # One-command local demo runner
└── README.md
```

---

## Setup & Execution

### Option A — Run Locally (Zero External Installs)
Requires **Python 3.10+**.

```powershell
# Run full flow: generate data -> initial -> incremental -> 9 tests -> dashboard
.\run_all.ps1
```

Or step-by-step:
```powershell
python data_generator/generate_sample_data.py --batch initial
python data_generator/generate_sample_data.py --batch incremental
python local/run_local_pipeline.py --batch initial
python local/run_local_pipeline.py --batch incremental
python -m unittest discover -s tests -v
python local/build_dashboard.py
```

Open `local/medflow_dashboard.html` in a browser to view the interactive Gold analytics report.

### Option A2 — Run Live Micro-Batch Streaming Demo Locally
```powershell
python local/stream_simulator.py --batches 3 --events-per-batch 15 --interval 0.5
```
Drops live encounter CSV micro-batches into `data/stream_landing/encounters/`, tracks processed files in `ops_stream_checkpoint`, and appends into `bronze_encounters_stream` and `silver_encounters` (`+45` events verified across 3 checkpoints).

### Option B — Deploy & Run on AWS + Databricks
1. Copy `.env.example` to `.env` for local reference and set your workspace host in `databricks.yml`.
2. Create schemas (`raw`, `bronze`, `silver`, `gold`, `ops`) and a managed volume (`/Volumes/workspace/raw/medflow_files`) or configure an S3 External Location.
3. Upload CSV batches:
   ```powershell
   databricks fs cp --recursive data/initial dbfs:/Volumes/workspace/raw/medflow_files/initial
   databricks fs cp --recursive data/incremental dbfs:/Volumes/workspace/raw/medflow_files/incremental
   ```
4. Deploy and run via Databricks Asset Bundles:
   ```powershell
   databricks auth login --host https://<your-workspace>.cloud.databricks.com
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   databricks bundle run medflow_e2e -t dev --var="batch_name=initial"
   databricks bundle run medflow_e2e -t dev --var="batch_name=incremental"
   ```

---

## Verified Outputs

### Local & Databricks Pipeline Counts (after `initial` + `incremental`)
| Layer | Table | Row Count |
|---|---|---:|
| Silver | `clinics` | `20` |
| Silver | `physicians` | `100` |
| Silver | `patients` | `1,003` |
| Silver | `encounters` | `3,120` |
| Silver | `claims` | `3,120` |
| Gold | `clinic_revenue_daily` | `367` |
| Gold | `patient_encounter_summary` | `1,003` |
| Gold | `physician_utilization` | `100` |

### Key Verified Business KPIs (from `local/medflow_local.db`)
- **Total Billed**: `₹2,92,56,950` · **Total Paid**: `₹1,78,11,178` · **Collection Rate**: `60.9%` · **Outstanding**: `₹1,14,45,772`

### Live Databricks Audit Sample (`workspace.ops.pipeline_audit`)
| layer | table_name | load_mode | rows_processed | status |
|---|---|---|---:|---|
| `SILVER` | `claims` | `MERGE` | `122` | `SUCCESS` |
| `SILVER` | `encounters` | `APPEND` | `120` | `SUCCESS` |
| `SILVER` | `patients` | `MERGE` | `5` | `SUCCESS` |
| `SILVER` | `physicians` | `FULL` | `0` | `SKIPPED_EMPTY` |
| `SILVER` | `clinics` | `FULL` | `0` | `SKIPPED_EMPTY` |
| `BRONZE` | `claims` | `APPEND` | `122` | `SUCCESS` |

### Automated Verification
- **Databricks Job Runs**: Both `initial` and `incremental` completed `TERMINATED SUCCESS` (`ALL DQ CHECKS PASSED`).
- **Unit & Integration Tests**: `9 / 9 OK` (`test_incremental_rerun_is_idempotent`, `test_paid_never_exceeds_billed`, `test_gold_no_orphan_clinics`, `test_audit_log_records_success`, and core merge/count checks).

---

## Challenges & Technical Decisions

- **Spark Connect Lazy Evaluation on Databricks Serverless**: During the first live incremental run, missing optional dimension files (`incremental/clinics.csv`) triggered `PATH_NOT_FOUND` on `count()` rather than `spark.read.load()`. Moving the action (`count()`) inside the `try/except` block resolved it for both classic Spark and Serverless Spark Connect.
- **SQL-First Silver & Gold**: Using pure Databricks SQL (`ROW_NUMBER()`, `MERGE INTO`, `WHERE NOT EXISTS`) keeps business logic readable across engineers and analysts while taking advantage of Photon.
- **Idempotency at Both Layers**: Bronze guards duplicate `_batch_name` replays; Silver deduplicates within the batch before applying `MERGE` / anti-join `APPEND`.
- **Zero-Cost Local Parity**: `local/run_local_pipeline.py` lets CI and reviewers execute and verify the pipeline without provisioning cloud compute.

## Future Improvements

- Replace batch CSV discovery with **Databricks Auto Loader (`cloudFiles`)** for scalable incremental ingestion from S3.
- Add **SCD Type 2** history tracking on `patients` for point-in-time payer/location reporting.
- Apply **Unity Catalog row/column masking** for PHI/PII columns (`first_name`, `last_name`, `date_of_birth`).
- Add **Liquid Clustering** on `service_date` and `clinic_id` for larger analytical volumes.
- Connect **Databricks AI/BI Dashboards** directly to `workspace.gold.*` for scheduled executive reporting.
