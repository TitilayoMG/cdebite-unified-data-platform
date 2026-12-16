

{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='shift_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('courier_shifts_incentives') }}

{% if is_incremental() %}
WHERE load_time >= (
    SELECT MAX(load_time) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}