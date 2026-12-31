# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Transformation (Pure Databricks SQL + Audit Logging)
# MAGIC Cleans, deduplicates (via `ROW_NUMBER()`), and loads Bronze → Silver using standard **Databricks SQL**:
# MAGIC - `clinics`, `physicians`: **FULL** (`CREATE OR REPLACE TABLE`)
# MAGIC - `patients`, `claims`: **MERGE** (`MERGE INTO ... WHEN MATCHED / WHEN NOT MATCHED`)
# MAGIC - `encounters`: **APPEND** (`INSERT INTO ... WHERE NOT EXISTS`)
# MAGIC
# MAGIC Every table execution is logged to `ops.pipeline_audit`.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "workspace")
dbutils.widgets.text("batch_name", "initial")

# COMMAND ----------

import uuid

catalog_name = dbutils.widgets.get("catalog_name").strip()
batch_name   = dbutils.widgets.get("batch_name").strip()
run_id       = f"dbr-silver-{uuid.uuid4().hex[:8]}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.silver")

def log_audit(table_name: str, mode: str, rows: int, status: str) -> None:
    spark.sql(f"""
        INSERT INTO {catalog_name}.ops.pipeline_audit
        VALUES ('{run_id}', 'SILVER', '{table_name}', '{mode}', {rows}, '{status}', current_timestamp())
    """)

CONFIG = [
    ("clinics",    "FULL",   "clinic_id",    "updated_at"),
    ("physicians", "FULL",   "physician_id", "updated_at"),
    ("patients",   "MERGE",  "patient_id",   "updated_at"),
    ("encounters", "APPEND", "encounter_id", "encounter_ts"),
    ("claims",     "MERGE",  "claim_id",     "updated_at"),
]

for tbl, mode, pk, order_col in CONFIG:
    bronze_tbl = f"{catalog_name}.bronze.{tbl}"
    silver_tbl = f"{catalog_name}.silver.{tbl}"

    row_count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM {bronze_tbl} WHERE _batch_name = '{batch_name}'"
    ).collect()[0]["cnt"]
    if row_count == 0:
        print(f"[SKIP] {tbl}: no rows in batch '{batch_name}'.")
        log_audit(tbl, mode, 0, "SKIPPED_EMPTY")
        continue

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW stg_{tbl} AS
        SELECT * EXCEPT (_rn), current_timestamp() AS _silver_updated_at
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY {pk}
                    ORDER BY {order_col} DESC, _ingested_at DESC
                ) AS _rn
            FROM {bronze_tbl}
            WHERE _batch_name = '{batch_name}'
              AND {pk} IS NOT NULL
        )
        WHERE _rn = 1
    """)

    table_exists = spark.catalog.tableExists(silver_tbl)

    if mode == "FULL" or not table_exists:
        spark.sql(f"CREATE OR REPLACE TABLE {silver_tbl} AS SELECT * FROM stg_{tbl}")
    elif mode == "APPEND":
        spark.sql(f"""
            INSERT INTO {silver_tbl}
            SELECT s.*
            FROM stg_{tbl} s
            WHERE NOT EXISTS (SELECT 1 FROM {silver_tbl} t WHERE t.{pk} = s.{pk})
        """)
    elif mode == "MERGE":
        cols = [f.name for f in spark.table(f"stg_{tbl}").schema.fields]
        update_set = ", ".join([f"t.{c} = s.{c}" for c in cols if c != pk])
        insert_cols = ", ".join(cols)
        insert_vals = ", ".join([f"s.{c}" for c in cols])

        spark.sql(f"""
            MERGE INTO {silver_tbl} AS t
            USING stg_{tbl} AS s
            ON t.{pk} = s.{pk}
            WHEN MATCHED THEN UPDATE SET {update_set}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """)
    else:
        raise ValueError(f"Unsupported load mode: {mode}")

    staged_cnt = spark.table(f"stg_{tbl}").count()
    log_audit(tbl, mode, staged_cnt, "SUCCESS")
    print(f"[OK] {tbl} -> {silver_tbl} ({mode}, rows={staged_cnt:,})")
