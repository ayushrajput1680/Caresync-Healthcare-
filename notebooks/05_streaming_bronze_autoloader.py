# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Streaming Bronze Ingestion (Databricks Auto Loader + Structured Streaming)
# MAGIC Continuously discovers and ingests new CSV encounter files from Amazon S3 / Unity Catalog Volumes
# MAGIC into `bronze.encounters_stream` with:
# MAGIC - **Auto Loader (`cloudFiles`)** incremental file discovery (tracks processed files via RocksDB/checkpoint)
# MAGIC - **Schema evolution (`addNewColumns`)** with rescued data column (`_rescued_data`)
# MAGIC - **`availableNow=True`** trigger for cost-efficient near-real-time micro-batches (or change to `processingTime="30 seconds"` for continuous streaming)

# COMMAND ----------

dbutils.widgets.text("catalog_name", "workspace")
dbutils.widgets.text("stream_source_path", "/Volumes/workspace/raw/medflow_files/stream_landing/encounters")
dbutils.widgets.text("checkpoint_path", "/Volumes/workspace/raw/medflow_files/_checkpoints/encounters_stream")
dbutils.widgets.text("schema_location", "/Volumes/workspace/raw/medflow_files/_schemas/encounters_stream")
dbutils.widgets.text("trigger_mode", "available_now")  # available_now | continuous

# COMMAND ----------

from pyspark.sql import functions as F

catalog_name       = dbutils.widgets.get("catalog_name").strip()
stream_source_path = dbutils.widgets.get("stream_source_path").strip()
checkpoint_path    = dbutils.widgets.get("checkpoint_path").strip()
schema_location    = dbutils.widgets.get("schema_location").strip()
trigger_mode       = dbutils.widgets.get("trigger_mode").strip().lower()

target_table = f"{catalog_name}.bronze.encounters_stream"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.bronze")

stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(stream_source_path)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

writer = (
    stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
)

if trigger_mode == "continuous":
    query = writer.trigger(processingTime="30 seconds").toTable(target_table)
else:
    query = writer.trigger(availableNow=True).toTable(target_table)

query.awaitTermination()
print(f"Auto Loader stream finished ({trigger_mode}) -> {target_table}")
