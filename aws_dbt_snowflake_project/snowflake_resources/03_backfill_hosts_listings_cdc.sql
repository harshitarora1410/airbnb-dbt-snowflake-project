-- =============================================================================
-- 03_backfill_hosts_listings_cdc.sql
-- Purpose : Idempotent, append-only historical baseline backfill for HOSTS
--           and LISTINGS into HOSTS_CDC and LISTINGS_CDC.
-- Why     : HOSTS_STREAM and LISTINGS_STREAM were created without
--           SHOW_INITIAL_ROWS = TRUE, after historical rows already existed.
-- Safety  :
--   - Processes HOSTS before LISTINGS.
--   - Wrapped in an explicit transaction (BEGIN / COMMIT).
--   - Never duplicates existing CDC rows, never overwrites newer CDC events,
--     and never resurrects soft-deleted tombstones (NOT EXISTS in *_CDC).
--   - Never supersedes pending stream events (NOT EXISTS in *_STREAM).
--   - Preserves original source created_at timestamps.
--   - Uses 'BACKFILL:<pk>' in cdc_row_id to distinguish baseline rows.
-- Run as  : AIRBNB_PIPELINE_ROLE (least-privilege; do NOT use ACCOUNTADMIN).
-- =============================================================================

USE DATABASE AIRBNB;
USE SCHEMA AIRBNB_SNOW_SCHEMA;

-- -----------------------------------------------------------------------------
-- 1. DRY-RUN PREVIEW (read-only) — verify eligible row counts before inserting
-- -----------------------------------------------------------------------------
SELECT 'HOSTS' AS entity, COUNT(*) AS eligible_rows
FROM AIRBNB.AIRBNB_SNOW_SCHEMA.HOSTS r
WHERE NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.HOSTS_CDC c
    WHERE c.host_id = r.host_id
)
AND NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.HOSTS_STREAM s
    WHERE s.host_id = r.host_id
)
UNION ALL
SELECT 'LISTINGS' AS entity, COUNT(*) AS eligible_rows
FROM AIRBNB.AIRBNB_SNOW_SCHEMA.LISTINGS r
WHERE NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.LISTINGS_CDC c
    WHERE c.listing_id = r.listing_id
)
AND NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.LISTINGS_STREAM s
    WHERE s.listing_id = r.listing_id
);

-- -----------------------------------------------------------------------------
-- 2. TRANSACTIONAL APPEND-ONLY BACKFILL (HOSTS first, then LISTINGS)
-- -----------------------------------------------------------------------------
BEGIN TRANSACTION;

INSERT INTO AIRBNB.AIRBNB_SNOW_SCHEMA.HOSTS_CDC (
    host_id,
    host_name,
    host_since,
    is_superhost,
    response_rate,
    created_at,
    cdc_operation,
    is_deleted,
    cdc_event_ts,
    cdc_seq,
    cdc_row_id
)
SELECT
    r.host_id,
    r.host_name,
    r.host_since,
    r.is_superhost,
    r.response_rate,
    r.created_at,
    'INSERT' AS cdc_operation,
    FALSE AS is_deleted,
    CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ AS cdc_event_ts,
    AIRBNB.AIRBNB_SNOW_SCHEMA.CDC_EVENT_SEQ.NEXTVAL AS cdc_seq,
    'BACKFILL:' || r.host_id::STRING AS cdc_row_id
FROM AIRBNB.AIRBNB_SNOW_SCHEMA.HOSTS r
WHERE NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.HOSTS_CDC c
    WHERE c.host_id = r.host_id
)
AND NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.HOSTS_STREAM s
    WHERE s.host_id = r.host_id
)
ORDER BY r.host_id;

INSERT INTO AIRBNB.AIRBNB_SNOW_SCHEMA.LISTINGS_CDC (
    listing_id,
    host_id,
    property_type,
    room_type,
    city,
    country,
    accommodates,
    bedrooms,
    bathrooms,
    price_per_night,
    created_at,
    cdc_operation,
    is_deleted,
    cdc_event_ts,
    cdc_seq,
    cdc_row_id
)
SELECT
    r.listing_id,
    r.host_id,
    r.property_type,
    r.room_type,
    r.city,
    r.country,
    r.accommodates,
    r.bedrooms,
    r.bathrooms,
    r.price_per_night,
    r.created_at,
    'INSERT' AS cdc_operation,
    FALSE AS is_deleted,
    CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ AS cdc_event_ts,
    AIRBNB.AIRBNB_SNOW_SCHEMA.CDC_EVENT_SEQ.NEXTVAL AS cdc_seq,
    'BACKFILL:' || r.listing_id::STRING AS cdc_row_id
FROM AIRBNB.AIRBNB_SNOW_SCHEMA.LISTINGS r
WHERE NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.LISTINGS_CDC c
    WHERE c.listing_id = r.listing_id
)
AND NOT EXISTS (
    SELECT 1 FROM AIRBNB.AIRBNB_SNOW_SCHEMA.LISTINGS_STREAM s
    WHERE s.listing_id = r.listing_id
)
ORDER BY r.listing_id;

COMMIT;
