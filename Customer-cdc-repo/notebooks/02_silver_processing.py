# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Silver Layer — Cleansing, Validation & Deduplication
# MAGIC
# MAGIC **Requirement:** Convert update_ts to timestamp, remove duplicates,
# MAGIC validate customer_id not null, ensure valid operations, handle late arriving events.
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC 1. Reads Bronze as a stream — only picks up new records since last run
# MAGIC 2. Casts `update_ts` from string to TimestampType
# MAGIC 3. Normalises casing and trims whitespace
# MAGIC 4. Filters null `customer_id` records
# MAGIC 5. Filters invalid operations — only INSERT and UPDATE allowed
# MAGIC 6. Deduplicates on `(customer_id, update_ts)`
# MAGIC 7. Applies watermark to handle late arriving events
# MAGIC 8. Writes via Delta MERGE — safe to rerun, no duplicates ever inserted

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage Account Name")
dbutils.widgets.text("container_delta", "delta", "Delta Container Name")
dbutils.widgets.text("bronze_table",    "bronze.customer_updates", "Bronze Table Name")
dbutils.widgets.text("silver_table",    "silver.customer_updates", "Silver Table Name")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 1 — Read Parameters and Build Paths

# COMMAND ----------

STORAGE_ACCOUNT = dbutils.widgets.get("storage_account")
CONTAINER_DELTA = dbutils.widgets.get("container_delta")
BRONZE_TABLE    = dbutils.widgets.get("bronze_table")
SILVER_TABLE    = dbutils.widgets.get("silver_table")

SILVER_DB  = SILVER_TABLE.split(".")[0]
SILVER_TBL = SILVER_TABLE.split(".")[1]

BRONZE_PATH     = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/bronze/customer_updates"
SILVER_PATH     = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/silver/customer_updates"
CHECKPOINT_PATH = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/checkpoints/silver"

print("Parameters received:")
print(f"  Storage Account : {STORAGE_ACCOUNT}")
print(f"  Bronze Path     : {BRONZE_PATH}")
print(f"  Silver Path     : {SILVER_PATH}")
print(f"  Checkpoint      : {CHECKPOINT_PATH}")
print(f"  Silver Table    : {SILVER_TABLE}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Late arriving events watermark
# Events arriving more than 7 days late are outside the processing window
# They still land in Bronze and are never lost — just not included in Silver aggregations
WATERMARK = "7 days"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 2 — Define Transformation Functions
# MAGIC
# MAGIC Each function handles one specific Silver responsibility.
# MAGIC Keeping them separate makes testing and debugging straightforward.

# COMMAND ----------

def cast_timestamps(df):
    """
    Cast update_ts from raw string to TimestampType.
    Bronze kept it as a string to avoid ingestion failures if
    the source format changed. Silver enforces the correct type.
    """
    return df.withColumn(
        "update_ts",
        F.to_timestamp(F.col("update_ts"), "yyyy-MM-dd'T'HH:mm:ss")
    )


def normalise(df):
    """
    Uppercase and trim all string columns.
    Handles mixed casing or padded whitespace from source systems.
    """
    return (
        df
        .withColumn("operation", F.upper(F.trim(F.col("operation"))))
        .withColumn("status",    F.upper(F.trim(F.col("status"))))
        .withColumn("name",      F.trim(F.col("name")))
        .withColumn("email",     F.trim(F.col("email")))
        .withColumn("city",      F.trim(F.col("city")))
    )


def filter_valid_records(df):
    """
    Remove records that fail data quality rules.
    Rule 1: customer_id must not be null — event cannot be linked without it.
    Rule 2: operation must be INSERT or UPDATE — DELETE is outside contract.
    """
    return (
        df
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("operation").isin(["INSERT", "UPDATE"]))
    )


def deduplicate(df):
    """
    Remove duplicate CDC events keyed on (customer_id, update_ts).
    The same customer cannot have two different states at the same timestamp.
    If duplicates exist the source system retried — keep the latest arrival.
    """
    window = (
        Window
        .partitionBy("customer_id", "update_ts")
        .orderBy(F.col("_ingestion_timestamp").desc())
    )
    return (
        df
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


print("Transformation functions defined.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 3 — Process Each Micro-Batch
# MAGIC
# MAGIC `foreachBatch` gives full DataFrame API access inside the streaming write.
# MAGIC This allows us to use Delta MERGE which plain streaming append does not support.
# MAGIC
# MAGIC The MERGE on `(customer_id, update_ts)` makes the write **idempotent** —
# MAGIC if the pipeline crashes and reruns, the same records are not inserted twice.

# COMMAND ----------

def process_silver_batch(batch_df, batch_id):
    """
    Applies all Silver transformations to one micro-batch
    and merges the result into the Silver Delta table.
    """
    # Apply all transformations in sequence
    df = cast_timestamps(batch_df)
    df = normalise(df)
    df = filter_valid_records(df)
    df = deduplicate(df)

    print(f"Batch {batch_id}: {df.count()} clean records to write")

    # MERGE into Silver — same (customer_id, update_ts) never inserted twice
    # This makes the write idempotent — safe to rerun after any failure
    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        (
            DeltaTable.forPath(spark, SILVER_PATH).alias("silver")
            .merge(
                df.alias("incoming"),
                """silver.customer_id = incoming.customer_id
                   AND silver.update_ts = incoming.update_ts"""
            )
            .whenMatchedUpdate(condition="false", set={})
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        # First run — Silver table does not exist yet
        df.write.format("delta").mode("overwrite").save(SILVER_PATH)

    print(f"Batch {batch_id}: write complete")


print("Batch processing function defined.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 4 — Run Silver Stream
# MAGIC
# MAGIC Reads Bronze as a stream — only picks up records added since the last run.
# MAGIC Watermark handles late arriving events.
# MAGIC Checkpoint tracks progress so each run continues from where it left off.

# COMMAND ----------

bronze_stream = (
    spark.readStream
    .format("delta")
    .load(BRONZE_PATH)
)

query = (
    bronze_stream
    .withWatermark("_ingestion_timestamp", WATERMARK)
    .writeStream
    .foreachBatch(process_silver_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()
print(f"Silver processing complete -> {SILVER_PATH}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 5 — Register Table in Metastore

# COMMAND ----------


spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
    USING DELTA
    LOCATION '{SILVER_PATH}'
""")

print(f"Registered: {SILVER_TABLE}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 6 — Preview Silver Table
# MAGIC
# MAGIC Expected: 5 clean records
# MAGIC - C101 duplicate removed
# MAGIC - C103 DELETE removed
# MAGIC - update_ts is now a proper timestamp

# COMMAND ----------

silver_df = spark.read.format("delta").load(SILVER_PATH)
print(f"Total Silver records (clean, validated, deduplicated): {silver_df.count()}")

display(
    silver_df
    .select("customer_id", "name", "city", "status", "operation", "update_ts")
    .orderBy("customer_id", "update_ts")
)
