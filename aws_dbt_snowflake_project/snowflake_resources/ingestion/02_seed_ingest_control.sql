-- =============================================================================
-- 02_seed_ingest_control.sql
-- Purpose : Idempotently seed INGEST_CONTROL with the three existing Airbnb
--           datasets (HOSTS, LISTINGS, BOOKINGS).
--
-- DESIGN DECISIONS (based on the existing repository):
--   * SOURCE_PATH is derived from the existing stage `snowstage`:
--       s3://snowbucketharshit1410/source/
--     and the file names used in the existing COPY INTO statements
--     (hosts.csv, listings.csv, bookings.csv).
--   * WATERMARK_COLUMN is intentionally NULL for all three datasets.
--     Raw HOSTS/LISTINGS/BOOKINGS all contain CREATED_AT (candidate), but the
--     current ingestion uses full COPY INTO from S3 with no established
--     incremental watermark policy. This remains a pending configuration
--     decision and must not be assumed.
--   * LAST_WATERMARK is initialized as NULL and is NEVER overwritten by this
--     script (runtime ingestion state belongs to the orchestrator).
--   * UPDATED_AT is set to the current Snowflake timestamp on insert/update.
--
-- Idempotency: SOURCE_NAME is the logical configuration key. MERGE inserts
--              missing configurations and only updates static configuration
--              fields when they intentionally differ from this seed; runtime
--              state (LAST_WATERMARK) and WATERMARK_COLUMN decisions are
--              preserved.
-- =============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRBNB;
USE SCHEMA AIRBNB_SNOW_SCHEMA;

MERGE INTO AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL AS t
USING (
    SELECT 'HOSTS'    AS SOURCE_NAME, 's3://snowbucketharshit1410/source/hosts.csv'    AS SOURCE_PATH, 'HOSTS'    AS TARGET_TABLE, 'INCREMENTAL' AS LOAD_TYPE, 1 AS LOAD_ORDER
    UNION ALL
    SELECT 'LISTINGS' AS SOURCE_NAME, 's3://snowbucketharshit1410/source/listings.csv' AS SOURCE_PATH, 'LISTINGS' AS TARGET_TABLE, 'INCREMENTAL' AS LOAD_TYPE, 2 AS LOAD_ORDER
    UNION ALL
    SELECT 'BOOKINGS' AS SOURCE_NAME, 's3://snowbucketharshit1410/source/bookings.csv' AS SOURCE_PATH, 'BOOKINGS' AS TARGET_TABLE, 'INCREMENTAL' AS LOAD_TYPE, 3 AS LOAD_ORDER
) AS s
ON t.SOURCE_NAME = s.SOURCE_NAME
WHEN NOT MATCHED THEN
    INSERT (
        SOURCE_NAME,
        SOURCE_PATH,
        TARGET_TABLE,
        LOAD_TYPE,
        WATERMARK_COLUMN,
        LAST_WATERMARK,
        IS_ACTIVE,
        LOAD_ORDER,
        UPDATED_AT
    )
    VALUES (
        s.SOURCE_NAME,
        s.SOURCE_PATH,
        s.TARGET_TABLE,
        s.LOAD_TYPE,
        NULL,
        NULL,
        TRUE,
        s.LOAD_ORDER,
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
    )
WHEN MATCHED AND (
        t.SOURCE_PATH  IS DISTINCT FROM s.SOURCE_PATH
     OR t.TARGET_TABLE IS DISTINCT FROM s.TARGET_TABLE
     OR t.LOAD_TYPE    IS DISTINCT FROM s.LOAD_TYPE
     OR t.IS_ACTIVE    IS DISTINCT FROM TRUE
     OR t.LOAD_ORDER   IS DISTINCT FROM s.LOAD_ORDER
)
THEN
    UPDATE SET
        SOURCE_PATH = s.SOURCE_PATH,
        TARGET_TABLE = s.TARGET_TABLE,
        LOAD_TYPE    = s.LOAD_TYPE,
        IS_ACTIVE    = TRUE,
        LOAD_ORDER   = s.LOAD_ORDER,
        UPDATED_AT   = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ;

-- -----------------------------------------------------------------------------
-- Validation queries (run manually after seeding)
-- -----------------------------------------------------------------------------
-- 1. Final control table contents
-- SELECT SOURCE_NAME, SOURCE_PATH, TARGET_TABLE, LOAD_TYPE, WATERMARK_COLUMN,
--        LAST_WATERMARK, IS_ACTIVE, LOAD_ORDER, UPDATED_AT
-- FROM AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL
-- ORDER BY LOAD_ORDER;

-- 2. Duplicate SOURCE_NAME values (expect 0 rows)
-- SELECT SOURCE_NAME, COUNT(*) AS cnt
-- FROM AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL
-- GROUP BY SOURCE_NAME
-- HAVING COUNT(*) > 1;

-- 3. Missing required configuration fields (expect 0 rows)
-- SELECT *
-- FROM AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL
-- WHERE SOURCE_NAME IS NULL
--    OR SOURCE_PATH IS NULL
--    OR TARGET_TABLE IS NULL
--    OR LOAD_TYPE IS NULL
--    OR IS_ACTIVE IS NULL
--    OR LOAD_ORDER IS NULL;

-- 4. Invalid LOAD_TYPE values (expect 0 rows)
-- SELECT SOURCE_NAME, LOAD_TYPE
-- FROM AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL
-- WHERE LOAD_TYPE NOT IN ('FULL', 'INCREMENTAL');

-- 5. Inactive datasets (informational)
-- SELECT SOURCE_NAME, LOAD_ORDER
-- FROM AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL
-- WHERE IS_ACTIVE = FALSE
-- ORDER BY LOAD_ORDER;
