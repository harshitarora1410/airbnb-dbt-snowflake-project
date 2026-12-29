{{ config(
    materialized = 'incremental',
    unique_key = 'host_id',
    incremental_strategy = 'merge',
    merge_exclude_columns = ['dbt_inserted_at']
) }}

with staged_cdc as (
    select
        host_id,
        host_name,
        host_since,
        is_superhost,
        response_rate,
        created_at,
        cdc_operation,
        coalesce(is_deleted, false) as is_deleted,
        cdc_event_ts,
        cdc_seq,
        {{ cdc_row_hash([
            'host_id',
            'host_name',
            'host_since',
            'is_superhost',
            'response_rate',
            'created_at'
        ]) }} as record_hash,
        current_timestamp()::timestamp_ntz as dbt_inserted_at,
        current_timestamp()::timestamp_ntz as dbt_updated_at
    from {{ source('staging', 'hosts_cdc') }}
    {% if is_incremental() %}
        where {{ cdc_watermark_filter('cdc_event_ts') }}
    {% endif %}
    {{ deduplicate_cdc_events('host_id', ['cdc_event_ts', 'cdc_seq']) }}
)

select
    s.host_id,
    s.host_name,
    s.host_since,
    s.is_superhost,
    s.response_rate,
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
    on s.host_id = t.host_id
where t.host_id is null
   or s.record_hash <> t.record_hash
   or coalesce(s.is_deleted, false) <> coalesce(t.is_deleted, false)
{% endif %}
