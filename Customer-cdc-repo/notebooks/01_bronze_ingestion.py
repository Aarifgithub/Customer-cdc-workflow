# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Bronze Layer — Raw CDC Ingestion using Auto Loader
# MAGIC
# MAGIC **Requirement:** Ingest raw CDC JSON data using Auto Loader, store records
# MAGIC without modification, add ingestion timestamp, maintain schema evolution support.
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC - Reads new JSON files from ADLS using Auto Loader (cloudFiles)
# MAGIC - Auto Loader tracks which files were already processed via checkpoint
# MAGIC - On each run only NEW files are picked up — never reprocesses old ones
# MAGIC - Adds `_ingestion_timestamp` and `_source_file` metadata
# MAGIC - Writes to Bronze Delta table with schema evolution enabled
# MAGIC

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters
# MAGIC Fill in the widgets before running.
# MAGIC In production these are passed automatically by Azure Data Factory.

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage Account Name")
dbutils.widgets.text("container_raw",   "raw",   "Raw Container Name")
dbutils.widgets.text("container_delta", "delta", "Delta Container Name")
dbutils.widgets.text("bronze_table",    "bronze.customer_updates", "Bronze Table Name")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 1 — Read Parameters and Build Paths

# COMMAND ----------

STORAGE_ACCOUNT = dbutils.widgets.get("storage_account")
CONTAINER_RAW   = dbutils.widgets.get("container_raw")
CONTAINER_DELTA = dbutils.widgets.get("container_delta")
BRONZE_TABLE    = dbutils.widgets.get("bronze_table")

BRONZE_DB  = BRONZE_TABLE.split(".")[0]
BRONZE_TBL = BRONZE_TABLE.split(".")[1]

RAW_PATH        = f"abfss://{CONTAINER_RAW}@{STORAGE_ACCOUNT}.dfs.core.windows.net/customer_updates"
BRONZE_PATH     = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/bronze/customer_updates"
CHECKPOINT_PATH = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/checkpoints/bronze"
SCHEMA_LOCATION = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/schema_store/bronze"

print("Parameters received:")
print(f"  Storage Account : {STORAGE_ACCOUNT}")
print(f"  Raw Path        : {RAW_PATH}")
print(f"  Bronze Path     : {BRONZE_PATH}")
print(f"  Checkpoint      : {CHECKPOINT_PATH}")
print(f"  Schema Store    : {SCHEMA_LOCATION}")
print(f"  Bronze Table    : {BRONZE_TABLE}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 2 — Define Schema
# MAGIC
# MAGIC `update_ts` is kept as STRING intentionally.
# MAGIC If the source system ever changes its timestamp format, Bronze still
# MAGIC ingests without crashing. Type casting happens in Silver.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

RAW_SCHEMA = StructType([
    StructField("customer_id", StringType(), True),
    StructField("name",        StringType(), True),
    StructField("email",       StringType(), True),
    StructField("city",        StringType(), True),
    StructField("status",      StringType(), True),
    StructField("operation",   StringType(), True),
    StructField("update_ts",   StringType(), True),
])

print("Schema defined.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 3 — Configure Auto Loader Stream
# MAGIC
# MAGIC Auto Loader monitors the ADLS raw path and picks up only NEW files on each run.
# MAGIC It stores a checkpoint so it never reprocesses the same file twice.
# MAGIC
# MAGIC Key options:
# MAGIC - `cloudFiles.format = json` — source file format
# MAGIC - `cloudFiles.schemaLocation` — persists schema across runs, avoids re-inference
# MAGIC - `cloudFiles.schemaEvolutionMode = addNewColumns` — if source adds a new field,
# MAGIC   Bronze absorbs it without breaking Silver or Gold downstream
# MAGIC - `trigger(availableNow=True)` — processes all pending files then stops.
# MAGIC   Replace with `processingTime="5 minutes"` for continuous streaming.

# COMMAND ----------

raw_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.inferColumnTypes", "false")
    .option("recursiveFileLookup", "true")
    .schema(RAW_SCHEMA)
    .load(RAW_PATH)
)


# _ingestion_timestamp : used for dedup tie-breaking in Silver
# _source_file         : lineage, traces each record to its source file
bronze_stream = (
    raw_stream
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_source_file",         F.input_file_name())
)

print("Auto Loader stream configured.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 4 — Write to Bronze Delta Table

# COMMAND ----------

query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .start(BRONZE_PATH)
)

query.awaitTermination()
print(f"Bronze ingestion complete -> {BRONZE_PATH}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 5 — Register Table in Metastore

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE}
    USING DELTA
    LOCATION '{BRONZE_PATH}'
""")

print(f"Registered: {BRONZE_TABLE}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 6 — Preview Bronze Table
# MAGIC
# MAGIC Note: `update_ts` is still a raw string here. This is correct.
# MAGIC All records are visible including duplicates and invalid operations.
# MAGIC Bronze is the immutable raw store — nothing is filtered here.

# COMMAND ----------

bronze_result = spark.read.format("delta").load(BRONZE_PATH)
print(f"Total Bronze records: {bronze_result.count()}")
print("update_ts is a raw string — Bronze does zero transformation.\n")

display(
    bronze_result
    .select(
        "customer_id", "name", "city", "status",
        "operation", "update_ts", "_ingestion_timestamp"
    )
    .orderBy("customer_id", "update_ts")
)

