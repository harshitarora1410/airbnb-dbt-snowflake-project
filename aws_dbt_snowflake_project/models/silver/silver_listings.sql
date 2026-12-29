{{ config(
    materialized = 'incremental',
    unique_key = 'listing_id',
    incremental_strategy = 'merge',
    merge_exclude_columns = ['dbt_inserted_at']
) }}

with source_changes as (
    select
        listing_id,
        host_id,
        property_type,
        city,
        room_type,
        bedrooms,
        bathrooms,
        accommodates,
        created_at,
        price_per_night,
        {{ tag('price_per_night') }} as price_per_night_tag,
        cdc_operation,
        coalesce(is_deleted, false) as is_deleted,
        cdc_event_ts,
        current_timestamp()::timestamp_ntz as dbt_inserted_at,
        current_timestamp()::timestamp_ntz as dbt_updated_at
    from {{ ref('bronze_listings') }}
    {% if is_incremental() %}
        where {{ cdc_watermark_filter('dbt_updated_at') }}
    {% endif %}
),

hashed_changes as (
    select
        listing_id,
        host_id,
        property_type,
        city,
        room_type,
        bedrooms,
        bathrooms,
        accommodates,
        created_at,
        price_per_night,
        price_per_night_tag,
        cdc_operation,
        is_deleted,
        cdc_event_ts,
        {{ cdc_row_hash([
            'listing_id',
            'host_id',
            'property_type',
            'city',
            'room_type',
            'bedrooms',
            'bathrooms',
            'accommodates',
            'created_at',
            'price_per_night',
            'price_per_night_tag'
        ]) }} as record_hash,
        dbt_inserted_at,
        dbt_updated_at
    from source_changes
)

select
    s.listing_id,
    s.host_id,
    s.property_type,
    s.city,
    s.room_type,
    s.bedrooms,
    s.bathrooms,
    s.accommodates,
    s.created_at,
    s.price_per_night,
    s.price_per_night_tag,
    s.cdc_operation,
    s.is_deleted,
    s.cdc_event_ts,
    s.record_hash,
    s.dbt_inserted_at,
    s.dbt_updated_at
from hashed_changes s
{% if is_incremental() %}
left join {{ this }} t
    on s.listing_id = t.listing_id
where t.listing_id is null
   or s.record_hash <> t.record_hash
   or coalesce(s.is_deleted, false) <> coalesce(t.is_deleted, false)
{% endif %}
