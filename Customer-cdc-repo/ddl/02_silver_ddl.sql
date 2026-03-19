-- =============================================================================
-- DDL : Silver Layer
-- Table : catalog.silver.customer_updates
-- Description : Cleansed, validated and deduplicated CDC events.
--               update_ts is cast to TIMESTAMP here.
-- Replace <storage_account> and <container_delta> with actual values while running DDL.
-- =============================================================================

CREATE TABLE IF NOT EXISTS catalog.silver.customer_updates
(
    customer_id          STRING    COMMENT 'Business key — validated not null in Silver',
    name                 STRING    COMMENT 'Customer full name — trimmed',
    email                STRING    COMMENT 'Customer email — trimmed',
    city                 STRING    COMMENT 'Customer city — trimmed',
    status               STRING    COMMENT 'Customer status — uppercased',
    operation            STRING    COMMENT 'CDC operation — uppercased, only INSERT or UPDATE allowed',
    update_ts            TIMESTAMP COMMENT 'Event timestamp — cast from Bronze string',
    _ingestion_timestamp TIMESTAMP COMMENT 'Inherited from Bronze, used for dedup tie-breaking',
    _source_file         STRING    COMMENT 'Inherited from Bronze for lineage'
)
USING DELTA
LOCATION 'abfss://<container_delta>@<storage_account>.dfs.core.windows.net/silver/customer_updates';

ALTER TABLE catalog.silver.customer_updates
SET TBLPROPERTIES (
    delta.enableChangeDataFeed       = true,
    delta.autoOptimize.optimizeWrite = true,
    delta.autoOptimize.autoCompact   = true
);
