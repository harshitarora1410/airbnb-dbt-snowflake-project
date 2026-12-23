{{ config(
    materialized = 'incremental',
    unique_key = 'booking_id',
    incremental_strategy = 'merge',
    merge_exclude_columns = ['dbt_inserted_at']
) }}

with staged_cdc as (
    select
        booking_id,
        listing_id,
        booking_date,
        nights_booked,
        booking_amount,
        cleaning_fee,
        service_fee,
        booking_status,
        created_at,
        cdc_operation,
        coalesce(is_deleted, false) as is_deleted,
        cdc_event_ts,
        cdc_seq,
        {{ cdc_row_hash([
            'booking_id',
            'listing_id',
            'booking_date',
            'nights_booked',
            'booking_amount',
            'cleaning_fee',
            'service_fee',
            'booking_status',
            'created_at'
        ]) }} as record_hash,
        current_timestamp()::timestamp_ntz as dbt_inserted_at,
        current_timestamp()::timestamp_ntz as dbt_updated_at
    from {{ source('staging', 'bookings_cdc') }}
    {% if is_incremental() %}
        where {{ cdc_watermark_filter('cdc_event_ts') }}
    {% endif %}
    {{ deduplicate_cdc_events('booking_id', ['cdc_event_ts', 'cdc_seq']) }}
)

select
    s.booking_id,
    s.listing_id,
    s.booking_date,
    s.nights_booked,
    s.booking_amount,
    s.cleaning_fee,
    s.service_fee,
    s.booking_status,
    s.created_at,
    s.cdc_operation,
    s.is_deleted,
    s.cdc_event_ts,
    s.cdc_seq,
    s.record_hash,
    s.dbt_inserted_at,
    s.dbt_updated_at
from staged_cdc s
{% if is_incremental() %}
left join {{ this }} t
    on s.booking_id = t.booking_id
where t.booking_id is null
   or s.record_hash <> t.record_hash
   or coalesce(s.is_deleted, false) <> coalesce(t.is_deleted, false)
{% endif %}
