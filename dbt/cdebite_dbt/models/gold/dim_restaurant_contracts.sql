
{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='contract_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('restuarant_commission_contracts') }}

{% if is_incremental() %}
WHERE load_time >= (
    SELECT MAX(load_time) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}