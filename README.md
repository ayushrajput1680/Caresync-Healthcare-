# MedFlow Lakehouse — End-to-End AWS + Databricks Data Engineering Project

An original, end-to-end healthcare **Medallion Architecture** data platform built for **AWS S3 + Databricks Unity Catalog + Delta Lake**, with a zero-dependency local runner and automated tests.

## Architecture

```
Synthetic CSV Feeds (initial & incremental)
   clinics · physicians · patients · encounters · claims
                         │
                         ▼
          01_bronze_ingest.py   (Amazon S3 → Bronze Delta, immutable + audit cols)
                         │
                         ▼
          02_silver_transform.py (Dedup + FULL / APPEND / Delta MERGE)
                         │
                         ▼
          03_gold_models.py     (clinic_revenue_daily, patient_encounter_summary, physician_utilization)
                         │
                         ▼
          04_data_quality.py    (Null/dup PK, non-negative billing, non-empty checks)
```

## Quick Start (Local — Zero Extra Installs)

```powershell
cd medflow_lakehouse

# 1. Generate original synthetic initial + incremental datasets
python data_generator/generate_sample_data.py --batch initial
python data_generator/generate_sample_data.py --batch incremental

# 2. Run initial + incremental medallion pipeline locally
python local/run_local_pipeline.py --batch initial
python local/run_local_pipeline.py --batch incremental

# 3. Run automated tests
python -m unittest discover -s tests -v
```

## Deploy to AWS + Databricks

1. Upload `data/initial/` and `data/incremental/` to your S3 bucket (`s3://<your-bucket>/medflow/raw/`).
2. Run `sql/01_catalog_setup.sql` in Databricks SQL Editor to create `medflow` Unity Catalog schemas.
3. Update `databricks.yml` with your Databricks workspace host and S3 bucket.
4. Deploy and run:
   ```powershell
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   ```
5. Query the Gold tables using `sql/02_gold_analytics.sql`.
