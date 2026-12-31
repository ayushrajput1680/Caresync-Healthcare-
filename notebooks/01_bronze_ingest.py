# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Ingestion (Amazon S3 → Delta Lake)
# MAGIC Ingests raw CSV feeds from S3 (`clinics`, `physicians`, `patients`, `encounters`, `claims`)
# MAGIC into immutable Bronze Delta tables with ingestion metadata.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "medflow")
dbutils.widgets.text("s3_source_root", "s3://yt-data-pipeline-bronze-ap/medflow/raw")
dbutils.widgets.text("batch_name", "initial")

# COMMAND ----------

from pyspark.sql import functions as F

catalog_name   = dbutils.widgets.get("catalog_name").strip()
s3_source_root = dbutils.widgets.get("s3_source_root").strip().rstrip("/")
batch_name     = dbutils.widgets.get("batch_name").strip()

TABLES = ["clinics", "physicians", "patients", "encounters", "claims"]
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.bronze")

for tbl in TABLES:
    src_path = f"{s3_source_root}/{batch_name}/{tbl}.csv"
    try:
        df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(src_path)
        )
    except Exception:
        print(f"Skipping {tbl}: {src_path} not present in batch '{batch_name}'.")
        continue

    out_df = (
        df.withColumn("_batch_name", F.lit(batch_name))
          .withColumn("_source_file", F.lit(src_path))
          .withColumn("_ingested_at", F.current_timestamp())
    )
    target = f"{catalog_name}.bronze.{tbl}"
    out_df.write.mode("append").option("mergeSchema", "true").saveAsTable(target)
    print(f"Appended {out_df.count():,} rows -> {target}")
