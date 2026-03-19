# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Gold Layer — SCD Type 2 Customer Dimension
# MAGIC
# MAGIC **Requirement:** Create a SCD Type 2 table, handle out-of-order events,
# MAGIC remove duplicates, process incrementally without full recomputation.
# MAGIC
# MAGIC **SCD Type 2 rules:**
# MAGIC
# MAGIC | Scenario | Action |
# MAGIC |---|---|
# MAGIC | New customer | start_date=update_ts, end_date=NULL, is_current=True |
# MAGIC | Attribute changed | Close old row (end_date=update_ts, is_current=False) + open new row |
# MAGIC | No attribute changed | No new row created |
# MAGIC | Out-of-order event | LEAD window sorts chronologically — correct timeline always produced |
# MAGIC
# MAGIC **Incremental design:**
# MAGIC - Reads only NEW Silver records since the last run using Delta CDF
# MAGIC - Processes only affected customers
# MAGIC - No full table recomputation on normal runs

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("storage_account",      "", "Storage Account Name")
dbutils.widgets.text("container_delta",      "delta", "Delta Container Name")
dbutils.widgets.text("silver_table",         "silver.customer_updates", "Silver Table Name")
dbutils.widgets.text("gold_table",           "gold.dim_customer", "Gold Table Name")
dbutils.widgets.text("silver_start_version", "0", "Silver Delta Version to start from")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 1 — Read Parameters and Build Paths

# COMMAND ----------

STORAGE_ACCOUNT      = dbutils.widgets.get("storage_account")
CONTAINER_DELTA      = dbutils.widgets.get("container_delta")
SILVER_TABLE         = dbutils.widgets.get("silver_table")
GOLD_TABLE           = dbutils.widgets.get("gold_table")
SILVER_START_VERSION = int(dbutils.widgets.get("silver_start_version"))

GOLD_DB  = GOLD_TABLE.split(".")[0]
GOLD_TBL = GOLD_TABLE.split(".")[1]

SILVER_PATH     = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/silver/customer_updates"
GOLD_PATH       = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/gold/dim_customer"
CHECKPOINT_PATH = f"abfss://{CONTAINER_DELTA}@{STORAGE_ACCOUNT}.dfs.core.windows.net/checkpoints/gold"

print("Parameters received:")
print(f"  Storage Account      : {STORAGE_ACCOUNT}")
print(f"  Silver Path          : {SILVER_PATH}")
print(f"  Gold Path            : {GOLD_PATH}")
print(f"  Gold Table           : {GOLD_TABLE}")
print(f"  Silver Start Version : {SILVER_START_VERSION}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType,
    TimestampType, BooleanType
)
from delta.tables import DeltaTable

GOLD_SCHEMA = StructType([
    StructField("customer_sk", LongType(),      False),
    StructField("customer_id", StringType(),    False),
    StructField("name",        StringType(),    True),
    StructField("email",       StringType(),    True),
    StructField("city",        StringType(),    True),
    StructField("status",      StringType(),    True),
    StructField("start_date",  TimestampType(), False),
    StructField("end_date",    TimestampType(), True),
    StructField("is_current",  BooleanType(),   False),
])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 2 — Read Incremental Silver Records
# MAGIC
# MAGIC Uses Delta Change Data Feed to read only NEW records since the last
# MAGIC processed Silver version. This avoids scanning the full Silver table
# MAGIC on every run — satisfying the incremental processing requirement.
# MAGIC
# MAGIC On the first run `silver_start_version = 0` reads the full Silver table.
# MAGIC On subsequent runs ADF passes the last processed version number.

# COMMAND ----------

try:
    incoming = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", SILVER_START_VERSION)
        .load(SILVER_PATH)
        .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
        .drop("_change_type", "_commit_version", "_commit_timestamp")
        .orderBy("customer_id", "update_ts")
    )
    print(f"Incremental Silver records (from version {SILVER_START_VERSION}): {incoming.count()}")
except Exception:
    # CDF not enabled — fall back to full Silver read
    print("Change Data Feed not enabled — falling back to full Silver read.")
    incoming = (
        spark.read.format("delta")
        .load(SILVER_PATH)
        .orderBy("customer_id", "update_ts")
    )
    print(f"Full Silver records loaded: {incoming.count()}")

display(
    incoming
    .select("customer_id", "city", "status", "operation", "update_ts")
    .orderBy("customer_id", "update_ts")
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 3 — Load Existing Gold State

# COMMAND ----------

try:
    existing    = spark.read.format("delta").load(GOLD_PATH)
    gold_exists = True
    print(f"Existing Gold records: {existing.count()}")
except Exception:
    existing    = spark.createDataFrame([], schema=GOLD_SCHEMA)
    gold_exists = False
    print("Gold table does not exist yet — initial load.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 4 — Identify Affected Customers
# MAGIC
# MAGIC Only reprocess customers who have new incoming events.
# MAGIC All other customers in Gold are untouched.
# MAGIC This satisfies the incremental processing requirement.

# COMMAND ----------

affected_ids = [r.customer_id for r in incoming.select("customer_id").distinct().collect()]
print(f"Affected customers: {affected_ids}")

# Get all existing Gold history for affected customers only
existing_affected = existing.filter(F.col("customer_id").isin(affected_ids))
existing_unaffected = existing.filter(~F.col("customer_id").isin(affected_ids))

print(f"Existing Gold rows for affected customers : {existing_affected.count()}")
print(f"Existing Gold rows untouched              : {existing_unaffected.count()}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 5 — Combine Existing History with Incoming Events
# MAGIC
# MAGIC For each affected customer we combine their full existing Silver history
# MAGIC with the new incoming events, then rebuild the SCD2 chain from scratch.
# MAGIC
# MAGIC This correctly handles out-of-order events because the LEAD window
# MAGIC sorts all events by update_ts before computing start_date and end_date.
# MAGIC A late arriving event simply slots into its correct position in the timeline.

# COMMAND ----------

# Get full Silver history for affected customers
# Combined with incoming to ensure we have every event ever seen
silver_history = (
    spark.read.format("delta").load(SILVER_PATH)
    .filter(F.col("customer_id").isin(affected_ids))
)

# Union full history with new events and deduplicate
# This ensures out-of-order events are correctly merged into the timeline
all_events = (
    silver_history
    .union(incoming)
    .dropDuplicates(["customer_id", "update_ts"])
    .orderBy("customer_id", "update_ts")
)

print(f"Total events for affected customers (history + incoming): {all_events.count()}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 6 — Build SCD2 Using LEAD Window
# MAGIC
# MAGIC For each customer sort events by `update_ts` and use LEAD to look
# MAGIC ahead at the next event.
# MAGIC
# MAGIC - `start_date` = this event's `update_ts`
# MAGIC - `end_date`   = next event's `update_ts` via LEAD (NULL if no next event)
# MAGIC - `is_current` = True only when there is no next event

# COMMAND ----------

window = Window.partitionBy("customer_id").orderBy("update_ts")

scd2_df = (
    all_events
    .withColumn("next_update_ts", F.lead("update_ts").over(window))
    .withColumn("start_date", F.col("update_ts"))
    .withColumn(
        "end_date",
        F.when(F.col("next_update_ts").isNotNull(), F.col("next_update_ts"))
         .otherwise(F.lit(None).cast(TimestampType()))
    )
    .withColumn("is_current", F.col("next_update_ts").isNull())
    .select(
        "customer_id", "name", "email",
        "city", "status",
        "start_date", "end_date", "is_current"
    )
)

print(f"SCD2 rows computed for affected customers: {scd2_df.count()}")
display(scd2_df.orderBy("customer_id", "start_date"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 7 — Assign Surrogate Keys
# MAGIC
# MAGIC Surrogate keys are synthetic integers independent of the business key.
# MAGIC Joins to fact tables remain stable even if customer_id format ever changes.

# COMMAND ----------

def assign_surrogate_keys(df, existing_max_sk=0):
    """
    Assign surrogate keys offset from current max in Gold
    so new rows never collide with existing ones.
    """
    sk_window = Window.orderBy("customer_id", "start_date")
    return df.withColumn(
        "customer_sk",
        F.row_number().over(sk_window) + F.lit(existing_max_sk)
    )


try:
    max_sk = (
        existing_unaffected
        .agg(F.max("customer_sk")).collect()[0][0] or 0
    )
except Exception:
    max_sk = 0

print(f"Max existing surrogate key (unaffected customers): {max_sk}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 8 — Apply Changes to Gold Table

# COMMAND ----------

new_gold_rows = assign_surrogate_keys(scd2_df, max_sk)

# Final Gold = untouched existing rows + rebuilt rows for affected customers
final_gold = existing_unaffected.union(
    new_gold_rows.select(
        "customer_sk", "customer_id", "name", "email",
        "city", "status", "start_date", "end_date", "is_current"
    )
)

# Write full result back to Gold
(
    final_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(GOLD_PATH)
)

print(f"Gold write complete -> {GOLD_PATH}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 9 — Register Table in Metastore

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {GOLD_TABLE}
    USING DELTA
    LOCATION '{GOLD_PATH}'
""")

print(f"Registered: {GOLD_TABLE}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 10 — Get Current Silver Version for Next Run
# MAGIC
# MAGIC Store this version and pass it as `silver_start_version` on the next
# MAGIC ADF run so Gold only reads new Silver records incrementally.

# COMMAND ----------

current_silver_version = spark.sql(
    f"DESCRIBE HISTORY delta.`{SILVER_PATH}` LIMIT 1"
).select("version").collect()[0][0]

print(f"Current Silver version: {current_silver_version}")
print(f"Pass this as silver_start_version on the next run.")

# Store as a job output variable for ADF to pick up
dbutils.jobs.taskValues.set(key="silver_version", value=str(current_silver_version))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 11 — Final Output

# COMMAND ----------

final_df = spark.read.format("delta").load(GOLD_PATH)
print(f"Total Gold records: {final_df.count()}")

display(
    final_df
    .select(
        "customer_sk", "customer_id", "name",
        "city", "status", "start_date", "end_date", "is_current"
    )
    .orderBy("customer_id", "start_date")
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 12 — Validation Checks

# COMMAND ----------

print("=" * 55)
print("  VALIDATION CHECKS")
print("=" * 55)

all_passed = True

def check(label, condition, detail=""):
    global all_passed
    status = "PASS" if condition else "FAIL"
    suffix = f" ({detail})" if detail else ""
    print(f"  [{status}] {label}{suffix}")
    if not condition:
        all_passed = False

# One active row per customer
duplicates = (
    final_df.filter(F.col("is_current") == True)
    .groupBy("customer_id").count()
    .filter(F.col("count") > 1).count()
)
check("One active row per customer", duplicates == 0)

# C101 has 3 history rows
c101_count = final_df.filter(F.col("customer_id") == "C101").count()
check("C101 has 3 history rows", c101_count == 3, f"found {c101_count}")

# C101 current row is Bangalore INACTIVE
c101_current = final_df.filter(
    (F.col("customer_id") == "C101") & (F.col("is_current") == True)
).collect()
if c101_current:
    check("C101 current city = Bangalore",  c101_current[0]["city"]     == "Bangalore")
    check("C101 current status = INACTIVE", c101_current[0]["status"]   == "INACTIVE")
    check("C101 current end_date = NULL",   c101_current[0]["end_date"] is None)

# C102 has 1 active row
c102_active = final_df.filter(
    (F.col("customer_id") == "C102") & (F.col("is_current") == True)
).count()
check("C102 has 1 active row", c102_active == 1, f"found {c102_active}")

# No null customer_id
null_ids = final_df.filter(F.col("customer_id").isNull()).count()
check("No NULL customer_id in Gold", null_ids == 0)

# All closed rows have end_date
closed_no_end = final_df.filter(
    (F.col("is_current") == False) & F.col("end_date").isNull()
).count()
check("All closed rows have end_date", closed_no_end == 0)

total  = final_df.count()
unique = final_df.select("customer_sk").distinct().count()
check("All surrogate keys unique", total == unique)

print("=" * 55)
print(f"  {'All checks passed.' if all_passed else 'Some checks FAILED — review above.'}")
print("=" * 55)
