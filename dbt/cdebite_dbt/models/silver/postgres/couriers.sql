

{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('postgres', 'postgres_couriers') }}

),

cleaned AS (

    SELECT
        CAST(courier_id AS STRING) AS courier_id,
        TRIM(full_name) AS full_name,
        TRIM(phone_number) AS phone_number,
        INITCAP(TRIM(city)) AS city,
        LOWER(TRIM(vehicle_type)) AS vehicle_type,
        CAST(created_at AS TIMESTAMP) AS created_at,
        source

    FROM source

)

SELECT *
FROM cleaned
WHERE courier_id IS NOT NULL
