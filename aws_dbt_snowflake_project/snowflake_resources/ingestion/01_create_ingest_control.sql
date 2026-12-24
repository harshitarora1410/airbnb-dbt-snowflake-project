-- =============================================================================
-- 01_create_ingest_control.sql
-- Purpose : Create the metadata-driven ingestion control table for the
--           Airbnb Snowflake pipeline.
--
-- INGEST_CONTROL stores one row per source dataset. A future Python
-- orchestrator will read active configurations (IS_ACTIVE = TRUE) ordered by
-- LOAD_ORDER, resolve the S3 source path and target table, process each
-- dataset, and then update LAST_WATERMARK after a successful load.
--
-- Target  : AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL
-- Idempotent: CREATE TABLE IF NOT EXISTS preserves any existing configuration
--             and runtime watermark state.
-- =============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRBNB;
USE SCHEMA AIRBNB_SNOW_SCHEMA;

CREATE TABLE IF NOT EXISTS AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL (
    SOURCE_NAME       VARCHAR(100)  NOT NULL,
    SOURCE_PATH       VARCHAR(1000),
    TARGET_TABLE      VARCHAR(100)  NOT NULL,
    LOAD_TYPE         VARCHAR(20)   NOT NULL,
    WATERMARK_COLUMN  VARCHAR(100),
    LAST_WATERMARK    TIMESTAMP_NTZ,
    IS_ACTIVE         BOOLEAN       NOT NULL DEFAULT TRUE,
    LOAD_ORDER        NUMBER(10, 0) NOT NULL,
    UPDATED_AT        TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
    PRIMARY KEY (SOURCE_NAME)
);
