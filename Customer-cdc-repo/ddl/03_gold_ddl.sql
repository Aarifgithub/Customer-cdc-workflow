-- =============================================================================
-- DDL : Gold Layer
-- Table : catalog.gold.dim_customer
-- Description : SCD Type 2 Customer Dimension table.
--               Maintains full history of every customer version.
-- Replace <storage_account> and <container_delta> with actual values while running DDL.
-- =============================================================================


CREATE TABLE IF NOT EXISTS catalog.gold.dim_customer
(
    customer_sk BIGINT    NOT NULL COMMENT 'Surrogate key — synthetic integer, stable across business key changes',
    customer_id STRING    NOT NULL COMMENT 'Business key from source system',
    name        STRING             COMMENT 'Customer full name for this version',
    email       STRING             COMMENT 'Customer email for this version',
    city        STRING             COMMENT 'Customer city for this version',
    status      STRING             COMMENT 'Customer status for this version',
    start_date  TIMESTAMP NOT NULL COMMENT 'When this version became effective',
    end_date    TIMESTAMP          COMMENT 'When this version was superseded. NULL means currently active.',
    is_current  BOOLEAN   NOT NULL COMMENT 'True for the single active version per customer'
)
USING DELTA
LOCATION 'abfss://<container_delta>@<storage_account>.dfs.core.windows.net/gold/dim_customer';

ALTER TABLE catalog.gold.dim_customer
SET TBLPROPERTIES (
    delta.enableChangeDataFeed       = true,
    delta.autoOptimize.optimizeWrite = true,
    delta.autoOptimize.autoCompact   = true,
    delta.dataSkippingNumIndexedCols = 4
);

-- Run these Command after initial load and periodically in production
-- Z-ORDER optimises for the most common query patterns on this table
OPTIMIZE gold.dim_customer
ZORDER BY (customer_id, is_current);
