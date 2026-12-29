{{ config(
    materialized = 'incremental',
    unique_key = 'booking_id',
    incremental_strategy = 'merge',
    merge_exclude_columns = ['dbt_inserted_at']
) }}

with source_changes as (
    select
        booking_id,
        booking_date,
        listing_id,
        {{ multiply('nights_booked', 'booking_amount', 2) }} as total_amount,
        cleaning_fee,
        service_fee,
        booking_status,
        created_at,
        cdc_operation,
        coalesce(is_deleted, false) as is_deleted,
        cdc_event_ts,
        current_timestamp()::timestamp_ntz as dbt_inserted_at,
        current_timestamp()::timestamp_ntz as dbt_updated_at
    from {{ ref('bronze_bookings') }}
    {% if is_incremental() %}
        where {{ cdc_watermark_filter('dbt_updated_at') }}
    {% endif %}
),

hashed_changes as (
    select
        booking_id,
        booking_date,
        listing_id,
        total_amount,
        cleaning_fee,
        service_fee,
        booking_status,
        created_at,
        cdc_operation,
        is_deleted,
        cdc_event_ts,
        {{ cdc_row_hash([
            'booking_id',
            'booking_date',
            'listing_id',
            'total_amount',
            'cleaning_fee',
            'service_fee',
            'booking_status',
            'created_at'
        ]) }} as record_hash,
        dbt_inserted_at,
        dbt_updated_at
    from source_changes
)

select
    s.booking_id,
    s.booking_date,
    s.listing_id,
    s.total_amount,
    s.cleaning_fee,
    s.service_fee,
    s.booking_status,
    s.created_at,
    s.cdc_operation,
    s.is_deleted,
    s.cdc_event_ts,
    s.record_hash,
    s.dbt_inserted_at,
    s.dbt_updated_at
from hashed_changes s
{% if is_incremental() %}
left join {{ this }} t
    on s.booking_id = t.booking_id
where t.booking_id is null
   or s.record_hash <> t.record_hash
   or coalesce(s.is_deleted, false) <> coalesce(t.is_deleted, false)
{% endif %}
