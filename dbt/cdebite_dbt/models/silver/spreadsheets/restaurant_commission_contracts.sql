

{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('spreadsheets', 'google_restuarant_commission_contracts') }}

),

cleaned AS (

    SELECT DISTINCT
        TRIM(CAST(contract_id AS STRING)) AS contract_id,
        TRIM(CAST(restaurant_id AS STRING)) AS restaurant_id,
        TRIM(CAST(restaurant_name AS STRING)) AS restaurant_name,
        CAST(commission_pct AS DECIMAL(5,2)) AS commission_pct,
        CAST(onboarding_fee AS DECIMAL(12,2)) AS onboarding_fee,
        CAST(effective_from AS DATE) AS effective_from,
        CAST(effective_to AS DATE) AS effective_to

    FROM source

)

SELECT *
FROM cleaned
WHERE contract_id IS NOT NULL