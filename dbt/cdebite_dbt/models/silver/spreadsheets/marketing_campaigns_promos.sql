
{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('spreadsheets', 'google_marketing_campaigns_promos') }}

),

cleaned AS (

    SELECT
        TRIM(campaign_promo_id) AS campaign_promo_id,
        TRIM(campaign_name) AS campaign_name,
        UPPER(TRIM(promo_code)) AS promo_code,
        LOWER(TRIM(discount_type)) AS discount_type,
        CAST(discount_value AS DECIMAL(10,2)) AS discount_value,
        CAST(min_order_subtotal AS DECIMAL(10,2)) AS min_order_subtotal,
        CAST(start_date AS DATE) AS start_date,
        CAST(end_date AS DATE) AS end_date,

        CASE
            WHEN UPPER(TRIM(target_city)) = 'ALL' THEN 'ALL'
            ELSE INITCAP(TRIM(target_city))
        END AS target_city,

        source

    FROM source

)

SELECT *
FROM cleaned
WHERE campaign_promo_id IS NOT NULL