

{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='user_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('users') }}

{% if is_incremental() %}
WHERE updated_at >= (
    SELECT MAX(updated_at) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}