-- =============================================================================
-- DDL : Bronze Layer
-- Table : catalog.bronze.customer_updates
-- Description : Raw CDC events ingested from ADLS with zero transformation.
--               update_ts is kept as STRING intentionally — cast in Silver.
-- Replace <storage_account> and <container_delta> with actual values while running DDL.
-- =============================================================================

CREATE TABLE IF NOT EXISTS catalog.bronze.customer_updates
(
    customer_id          STRING    COMMENT 'Business key from source system',
    name                 STRING    COMMENT 'Customer full name',
    email                STRING    COMMENT 'Customer email address',
    city                 STRING    COMMENT 'Customer city',
    status               STRING    COMMENT 'Customer status from source',
    operation            STRING    COMMENT 'CDC operation type — INSERT, UPDATE etc.',
    update_ts            STRING    COMMENT 'Event timestamp as raw string — cast to timestamp in Silver',
    _ingestion_timestamp TIMESTAMP COMMENT 'Timestamp when this record landed in Bronze',
    _source_file         STRING    COMMENT 'ADLS path of the file this record came from'
)
USING DELTA
LOCATION 'abfss://<container_delta>@<storage_account>.dfs.core.windows.net/bronze/customer_updates';

ALTER TABLE catalog.bronze.customer_updates
SET TBLPROPERTIES (
    delta.enableChangeDataFeed    = true,
    delta.autoOptimize.optimizeWrite = true,
    delta.autoOptimize.autoCompact   = true
);
