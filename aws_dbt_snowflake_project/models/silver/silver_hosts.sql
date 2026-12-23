{{ config(
    materialized = 'incremental',
    unique_key = 'host_id',
    incremental_strategy = 'merge',
    merge_exclude_columns = ['dbt_inserted_at']
) }}

with source_changes as (
    select
        host_id,
        replace(host_name, ' ', '_') as host_name,
        is_superhost,
        response_rate,
        case
            when response_rate > 95 then 'very good'
            when response_rate > 85 then 'good'
            when response_rate > 75 then 'AVG tbh'
            when response_rate > 65 then 'bruhh whats that?'
            else 'poor'
        end as host_responce_rate_review,
        created_at,
        cdc_operation,
        coalesce(is_deleted, false) as is_deleted,
        cdc_event_ts,
        record_hash as source_record_hash,
        current_timestamp()::timestamp_ntz as dbt_inserted_at,
        current_timestamp()::timestamp_ntz as dbt_updated_at
    from {{ ref('bronze_hosts') }}
    {% if is_incremental() %}
        where {{ cdc_watermark_filter('dbt_updated_at') }}
    {% endif %}
),

hashed_changes as (
    select
        host_id,
        host_name,
        is_superhost,
        response_rate,
        host_responce_rate_review,
        created_at,
        cdc_operation,
        is_deleted,
        cdc_event_ts,
        {{ cdc_row_hash([
            'host_id',
            'host_name',
            'is_superhost',
            'response_rate',
            'host_responce_rate_review',
            'created_at'
        ]) }} as record_hash,
        dbt_inserted_at,
        dbt_updated_at
    from source_changes
)

select
    s.host_id,
    s.host_name,
    s.is_superhost,
    s.response_rate,
    s.host_responce_rate_review,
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
    on s.host_id = t.host_id
where t.host_id is null
   or s.record_hash <> t.record_hash
   or coalesce(s.is_deleted, false) <> coalesce(t.is_deleted, false)
{% endif %}
