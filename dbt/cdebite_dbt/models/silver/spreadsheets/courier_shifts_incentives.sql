

{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('spreadsheets', 'google_courier_shifts_incentives') }}

),

cleaned AS (

    SELECT
        -- Identifiers
        TRIM(shift_id) AS shift_id,
        CAST(courier_id AS STRING) AS courier_id,

        -- Courier information
        INITCAP(TRIM(city)) AS city,
        LOWER(TRIM(vehicle_type)) AS vehicle_type,

        -- Shift schedule
        CAST(shift_start_ts AS TIMESTAMP) AS shift_start_ts,
        CAST(shift_end_ts AS TIMESTAMP) AS shift_end_ts,

        -- Compensation
        CAST(base_hourly_rate AS DECIMAL(10,2)) AS base_hourly_rate,
        CAST(peak_bonus_per_order AS DECIMAL(10,2)) AS peak_bonus_per_order,

        -- Ingestion metadata
        source

    FROM source

)

SELECT *
FROM cleaned