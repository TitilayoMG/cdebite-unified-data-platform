

{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='ping_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('driver_gps_pings') }}

{% if is_incremental() %}
WHERE received_at >= (
    SELECT MAX(received_at) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}