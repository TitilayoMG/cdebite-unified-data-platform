
{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='ticket_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('support_refunds_disputes') }}

{% if is_incremental() %}
WHERE created_at >= (
    SELECT MAX(created_at) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}