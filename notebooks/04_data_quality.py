# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Automated Data Quality Checks

# COMMAND ----------

dbutils.widgets.text("catalog_name", "medflow")
catalog_name = dbutils.widgets.get("catalog_name").strip()

CHECKS = [
    ("silver.patients_no_null_pk",    f"SELECT COUNT(*) AS c FROM {catalog_name}.silver.patients WHERE patient_id IS NULL", lambda v: v == 0),
    ("silver.patients_unique_pk",     f"SELECT COUNT(*) - COUNT(DISTINCT patient_id) AS c FROM {catalog_name}.silver.patients", lambda v: v == 0),
    ("silver.claims_non_negative",    f"SELECT COUNT(*) AS c FROM {catalog_name}.silver.claims WHERE billed_amount < 0 OR paid_amount < 0", lambda v: v == 0),
    ("gold.revenue_non_empty",        f"SELECT COUNT(*) AS c FROM {catalog_name}.gold.clinic_revenue_daily", lambda v: v > 0),
    ("gold.patient_summary_non_empty",f"SELECT COUNT(*) AS c FROM {catalog_name}.gold.patient_encounter_summary", lambda v: v > 0),
]

failures = []
for name, sql, ok_fn in CHECKS:
    val = spark.sql(sql).collect()[0]["c"]
    passed = ok_fn(val)
    print(f"{name:<32} value={val:<6} {'PASS' if passed else 'FAIL'}")
    if not passed:
        failures.append(f"{name}={val}")

if failures:
    raise RuntimeError("DQ failures: " + ", ".join(failures))
dbutils.notebook.exit("ALL DQ CHECKS PASSED")
