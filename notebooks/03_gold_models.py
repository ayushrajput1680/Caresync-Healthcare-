# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Analytical Models
# MAGIC Builds three business-ready Delta tables using **Databricks SQL** and logs execution metrics to `ops.pipeline_audit`:
# MAGIC 1. `gold.clinic_revenue_daily`
# MAGIC 2. `gold.patient_encounter_summary`
# MAGIC 3. `gold.physician_utilization`

# COMMAND ----------

dbutils.widgets.text("catalog_name", "workspace")
catalog_name = dbutils.widgets.get("catalog_name").strip()

# COMMAND ----------

import uuid

run_id = f"dbr-gold-{uuid.uuid4().hex[:8]}"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.gold")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.ops")

def log_audit(table_name: str, rows: int, status: str) -> None:
    spark.sql(f"""
        INSERT INTO {catalog_name}.ops.pipeline_audit
        VALUES ('{run_id}', 'GOLD', '{table_name}', 'FULL', {rows}, '{status}', current_timestamp())
    """)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog_name}.gold.clinic_revenue_daily AS
SELECT
    c.clinic_id,
    c.clinic_name,
    c.city,
    c.state,
    CAST(e.encounter_ts AS DATE)                        AS service_date,
    COUNT(DISTINCT e.encounter_id)                      AS encounter_count,
    COUNT(DISTINCT e.patient_id)                        AS unique_patients,
    ROUND(SUM(cl.billed_amount), 2)                     AS total_billed,
    ROUND(SUM(cl.paid_amount), 2)                       AS total_paid,
    ROUND(SUM(cl.billed_amount - cl.paid_amount), 2)    AS outstanding_balance
FROM {catalog_name}.silver.encounters e
JOIN {catalog_name}.silver.clinics    c  ON e.clinic_id    = c.clinic_id
LEFT JOIN {catalog_name}.silver.claims cl ON e.encounter_id = cl.encounter_id
GROUP BY c.clinic_id, c.clinic_name, c.city, c.state, CAST(e.encounter_ts AS DATE)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog_name}.gold.patient_encounter_summary AS
WITH enc_agg AS (
    SELECT
        patient_id,
        COUNT(*) AS total_encounters,
        MAX(CAST(encounter_ts AS DATE)) AS last_visit_date
    FROM {catalog_name}.silver.encounters
    GROUP BY patient_id
),
claim_agg AS (
    SELECT
        patient_id,
        ROUND(SUM(billed_amount), 2) AS total_billed,
        ROUND(SUM(paid_amount), 2)   AS total_paid
    FROM {catalog_name}.silver.claims
    GROUP BY patient_id
)
SELECT
    p.patient_id,
    CONCAT(p.first_name, ' ', p.last_name)                     AS full_name,
    p.gender,
    p.city,
    p.state,
    p.payer_name,
    COALESCE(ea.total_encounters, 0)                           AS total_encounters,
    ea.last_visit_date,
    COALESCE(ca.total_billed, 0.0)                             AS total_billed,
    COALESCE(ca.total_paid, 0.0)                               AS total_paid,
    ROUND(COALESCE(ca.total_billed, 0.0) - COALESCE(ca.total_paid, 0.0), 2) AS outstanding_balance
FROM {catalog_name}.silver.patients p
LEFT JOIN enc_agg   ea ON p.patient_id = ea.patient_id
LEFT JOIN claim_agg ca ON p.patient_id = ca.patient_id
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog_name}.gold.physician_utilization AS
SELECT
    ph.physician_id,
    ph.full_name                                 AS physician_name,
    ph.specialty,
    c.clinic_name,
    COUNT(e.encounter_id)                        AS total_encounters,
    COUNT(DISTINCT e.patient_id)                 AS unique_patients,
    ROUND(AVG(e.duration_minutes), 1)            AS avg_duration_minutes
FROM {catalog_name}.silver.physicians ph
JOIN {catalog_name}.silver.clinics    c ON ph.clinic_id    = c.clinic_id
LEFT JOIN {catalog_name}.silver.encounters e ON ph.physician_id = e.physician_id
GROUP BY ph.physician_id, ph.full_name, ph.specialty, c.clinic_name
""")

for tbl in ("clinic_revenue_daily", "patient_encounter_summary", "physician_utilization"):
    cnt = spark.table(f"{catalog_name}.gold.{tbl}").count()
    log_audit(tbl, cnt, "SUCCESS")
    print(f"[OK] gold.{tbl}: {cnt:,} rows")
