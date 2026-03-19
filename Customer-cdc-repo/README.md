# Customer CDC Pipeline

A three-layer data pipeline built with **PySpark | Delta Lake | Azure Data Factory | Databricks** that tracks customer changes over time.

---

## What This Does

We built this to handle customer data updates coming in constantly. Instead of just overwriting customer records, we keep a full history with SCD Type 2—so you can see when each customer's details changed and what they were before.

**The flow:** JSON files → ADLS → Bronze (raw) → Silver (clean) → Gold (dimension with history)

---

## How It Works (Real Quick)

1. New JSON files land in ADLS (`/raw/customer_updates/`)
2. workflow wakes up and kicks off the process as soon as autoloader receive new file.
3. Three notebooks run back-to-back: Bronze → Silver → Gold
4. Each layer does its job and hands off to the next  
5. End result: A customer dimension table that never forgets

---

## Folder Structure

```
final_repo/
├── notebooks/
│   ├── 01_bronze_ingestion.py       # Read RAW data, no cleanup
│   ├── 02_silver_processing.py      # Clean and validate
│   └── 03_gold_scd2.py              # Build dimension with history
│
├── ddl/
│   ├── 01_bronze_ddl.sql
│   ├── 02_silver_ddl.sql
│   └── 03_gold_ddl.sql
│
├── workflow/
│   └── customer_cdc_workflow.json  # The workflow base trigger setup for excecting the notebooks in sequence.
│
├── data/
│   ├── sample_cdc_format.md                # About Test data - initial loads
└── README.md (you are here)
```

---

## Setting Parameters

Each notebook takes these widget values. Set them before you run:

| Param | What It Is | Example |
|---|---|---|
| `storage_account` | ADLS account name | `stcustcdcprd` |
| `container_raw` | Where raw JSON lands | `raw` |
| `container_delta` | Where Delta tables live | `delta` |
| `bronze_table` | Bronze table name | `bronze.customer_updates` |
| `silver_table` | Silver table name | `silver.customer_updates` |
| `gold_table` | Gold dimension table | `gold.dim_customer` |

---

## What Each Notebook Does

### 01_bronze_ingestion.py

**Job:** Grab raw JSON, dump it into Delta as-is.

- Reads all `.json` files from ADLS raw folder
- Adds `_ingestion_timestamp` so we know when it arrived
- Adds `_source_file` to track which file it came from
- Leaves timestamps as strings (no casting yet)
- Writes to bronze.customer_updates

**Why do it this way?** Bronze is the "trust nothing" layer. We just ingest and move on. Type conversion happens next door in Silver.

---

### 02_silver_processing.py

**Job:** Clean up the mess from Bronze.

- Cast timestamps from string to proper TIMESTAMP type
- Uppercase and trim all text (no leading/trailing spaces)
- Kick out any records with missing customer_id
- Only keep INSERT and UPDATE events (drop everything else)
- Remove duplicates (same customer_id + same timestamp = one record wins)
- Sort by customer_id and update_ts

**Why do it this way?** Silver is "trustworthy data." This layer exists so Gold doesn't have to deal with garbage.

---

### 03_gold_scd2.py

**Job:** Build a customer dimension that remembers everything.

- Groups all events by customer_id
- Orders them chronologically
- Uses a LEAD window function to know when the next change happens
- For each version of a customer, sets:
  - `start_date` = when this version became active
  - `end_date` = when it expired (NULL if it's still active)
  - `is_current` = True only if this is the latest version
- Assigns a surrogate key (`customer_sk`)

**Why SCD Type 2?** Say customer C101 moved from Delhi to Bangalore. We don't delete the Delhi record. We mark it expired and create a new active Bangalore record. Query the table and you'll see their entire journey.

**Data checks we run:**
1. No fake surrogate keys (all customer_sk must exist)
2. All customers must have an ID
3. start_date always comes before end_date
4. Each customer has exactly one "current" record
5. Date ranges never overlap
6. Records are in chronological order
7. No customer appears zero times

---

## Table Schemas

### bronze.customer_updates
```
customer_id          (STRING)   - As it came in
city                 (STRING)   - As it came in
status               (STRING)   - As it came in
update_ts            (STRING)   - Still a string, not parsed
_ingestion_timestamp (TIMESTAMP) - When we received it
_source_file         (STRING)   - Which input file this row came from
```

### silver.customer_updates
```
customer_id (STRING)    - Trimmed and uppercase
city        (STRING)    - Trimmed and uppercase
status      (STRING)    - Trimmed and uppercase
update_ts   (TIMESTAMP) - Properly typed timestamp
```

### gold.dim_customer
```
customer_sk (BIGINT)     - Surrogate key
customer_id (STRING)     - The real customer ID
city        (STRING)     - Their city
status      (STRING)     - Their status (ACTIVE, INACTIVE, etc.)
start_date  (TIMESTAMP)  - When this version started
end_date    (TIMESTAMP)  - When it ended (NULL if still active)
is_current  (BOOLEAN)    - True = this is the current version
```

---

## Example: A Customer's Journey

**Input (one customer, three updates):**
```json
{"customer_id": "C101", "city": "Delhi", "status": "ACTIVE", "update_ts": "2026-03-01 09:00:00"}
{"customer_id": "C101", "city": "Bangalore", "status": "ACTIVE", "update_ts": "2026-03-02 10:00:00"}
{"customer_id": "C101", "city": "Bangalore", "status": "INACTIVE", "update_ts": "2026-03-03 12:00:00"}
```

**Output in gold.dim_customer:**
```
customer_sk | customer_id | city       | status   | start_date          | end_date            | is_current
1           | C101        | Delhi      | ACTIVE   | 2026-03-01 09:00:00 | 2026-03-02 10:00:00 | false
2           | C101        | Bangalore  | ACTIVE   | 2026-03-02 10:00:00 | 2026-03-03 12:00:00 | false
3           | C101        | Bangalore  | INACTIVE | 2026-03-03 12:00:00 | NULL                | true
```

See? Full history. No data lost.

---

## Getting Started

1. **Set up ADLS:** Create a folder `raw/customer_updates/` in your ADLS container

2. **Add test data:** Copy the three JSON files from `/data/` into that folder

3. **Import notebooks:** Add the three notebooks to your Databricks workspace

4. **Fill in the parameters:** At the top of each notebook, set the widget values (storage account, container names, table names)

5. **Run them in order:** 01 → 02 → 03 using databricks workflow

6. **Check results:** Query `gold.dim_customer` and you'll see the dimension table with history

---

## Testing

The three JSON files in `/data/` show what the pipeline handles:
- **batch_1.json** — Fresh customer records (inserts)
- **batch_2.json** — Customers moving cities (updates)
- **batch_3.json** — Status changes (active → inactive)

Run all three sequentially and watch the Gold table build up. Each batch overwrites previous data in Bronze/Silver, but Gold keeps all history.

---

## Troubleshooting

| Problem | Fix |
|---|---|
| Can't read ADLS | Double-check your storage account name and container name in the widgets |
| Duplicate records in Gold | Silver's dedup may have missed something. Check that update_ts values are formatted consistently |
| Records are out of order | The LEAD function should handle this, but if they're jumbled, make sure your timestamps are sorted right in Silver |
| Some records disappeared | Silver filters to INSERT and UPDATE only. Check your source JSON to make sure status values are correct |
| Null customer_ids in output | Silver removes these. Check your raw data |

---


