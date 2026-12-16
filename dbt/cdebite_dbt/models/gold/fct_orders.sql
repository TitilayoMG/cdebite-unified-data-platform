
{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='order_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('orders') }}

{% if is_incremental() %}
WHERE updated_at >= (
    SELECT MAX(updated_at) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}