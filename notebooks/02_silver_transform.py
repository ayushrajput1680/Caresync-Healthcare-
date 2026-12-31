# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Transformation (Clean, Deduplicate, Delta MERGE)
# MAGIC - `clinics`, `physicians`: **FULL** overwrite
# MAGIC - `patients`, `claims`: **MERGE** (deduped by latest `updated_at`)
# MAGIC - `encounters`: **APPEND** (deduped by `encounter_id`)

# COMMAND ----------

dbutils.widgets.text("catalog_name", "medflow")
dbutils.widgets.text("batch_name", "initial")

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

catalog_name = dbutils.widgets.get("catalog_name").strip()
batch_name   = dbutils.widgets.get("batch_name").strip()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.silver")

CONFIG = [
    ("clinics",    "FULL",   "clinic_id",    "updated_at"),
    ("physicians", "FULL",   "physician_id", "updated_at"),
    ("patients",   "MERGE",  "patient_id",   "updated_at"),
    ("encounters", "APPEND", "encounter_id", "encounter_ts"),
    ("claims",     "MERGE",  "claim_id",     "updated_at"),
]

for tbl, mode, pk, order_col in CONFIG:
    bronze_df = (
        spark.read.table(f"{catalog_name}.bronze.{tbl}")
        .filter(F.col("_batch_name") == batch_name)
    )
    if bronze_df.rdd.isEmpty():
        print(f"No rows for {tbl} in batch '{batch_name}'.")
        continue

    # Deduplicate within the incoming batch
    w = Window.partitionBy(pk).orderBy(F.col(order_col).desc_nulls_last(), F.col("_ingested_at").desc())
    clean_df = (
        bronze_df
        .filter(F.col(pk).isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    target = f"{catalog_name}.silver.{tbl}"
    if mode == "FULL" or not spark.catalog.tableExists(target):
        clean_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    elif mode == "APPEND":
        existing_keys = spark.read.table(target).select(pk)
        new_rows = clean_df.join(existing_keys, on=pk, how="left_anti")
        new_rows.write.mode("append").option("mergeSchema", "true").saveAsTable(target)
    elif mode == "MERGE":
        DeltaTable.forName(spark, target).alias("t").merge(
            clean_df.alias("s"), f"t.{pk} = s.{pk}"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    print(f"Processed {tbl} -> {target} ({mode})")
