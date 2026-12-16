

{{
    config(
        materialized='incremental',
        schema='gold',
        unique_key='campaign_promo_id',
        incremental_strategy='merge'
    )
}}

SELECT *
FROM {{ ref('marketing_campaigns_promos') }}

{% if is_incremental() %}
WHERE load_time >= (
    SELECT MAX(load_time) - INTERVAL 1 DAY
    FROM {{ this }}
)
{% endif %}