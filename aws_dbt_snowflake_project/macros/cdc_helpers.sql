{% macro cdc_row_hash(columns) %}
    sha2(
        concat_ws(
            '||',
            {% for col in columns %}
                coalesce(to_varchar({{ col }}), '__NULL__'){% if not loop.last %},{% endif %}
            {% endfor %}
        ),
        256
    )
{% endmacro %}


{% macro cdc_watermark_filter(watermark_col, lookback_minutes=none) %}
    {%- set lookback = lookback_minutes if lookback_minutes is not none else var('cdc_lookback_minutes', 60) -%}
    (
        {{ watermark_col }} is null
        or {{ watermark_col }} >= (
            select dateadd(
                'minute',
                -{{ lookback }},
                coalesce(max({{ watermark_col }}), to_timestamp_ntz('1900-01-01 00:00:00'))
            )
            from {{ this }}
        )
    )
{% endmacro %}


{% macro deduplicate_cdc_events(unique_key, order_cols) %}
    qualify row_number() over (
        partition by {{ unique_key }}
        order by
            {% for col in order_cols %}
                {{ col }} desc nulls last{% if not loop.last %},{% endif %}
            {% endfor %}
    ) = 1
{% endmacro %}
