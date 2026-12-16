

{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='event_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('app_events') }}

{% if is_incremental() %}
WHERE ingested_at >= (
    SELECT MAX(ingested_at) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}