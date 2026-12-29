{{ config(
    materialized = 'incremental',
    unique_key = 'listing_id',
    incremental_strategy = 'merge',
    merge_exclude_columns = ['dbt_inserted_at']
) }}

with staged_cdc as (
    select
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
        coalesce(is_deleted, false) as is_deleted,
        cdc_event_ts,
        cdc_seq,
        {{ cdc_row_hash([
            'listing_id',
            'host_id',
            'property_type',
            'room_type',
            'city',
            'country',
            'accommodates',
            'bedrooms',
            'bathrooms',
            'price_per_night',
            'created_at'
        ]) }} as record_hash,
        current_timestamp()::timestamp_ntz as dbt_inserted_at,
        current_timestamp()::timestamp_ntz as dbt_updated_at
    from {{ source('staging', 'listings_cdc') }}
    {% if is_incremental() %}
        where {{ cdc_watermark_filter('cdc_event_ts') }}
    {% endif %}
    {{ deduplicate_cdc_events('listing_id', ['cdc_event_ts', 'cdc_seq']) }}
)

select
    s.listing_id,
    s.host_id,
    s.property_type,
    s.room_type,
    s.city,
    s.country,
    s.accommodates,
    s.bedrooms,
    s.bathrooms,
    s.price_per_night,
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
    on s.listing_id = t.listing_id
where t.listing_id is null
   or s.record_hash <> t.record_hash
   or coalesce(s.is_deleted, false) <> coalesce(t.is_deleted, false)
{% endif %}
