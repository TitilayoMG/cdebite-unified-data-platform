

{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='order_item_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('order_items') }}

{% if is_incremental() %}
WHERE created_at >= (
    SELECT MAX(created_at) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}