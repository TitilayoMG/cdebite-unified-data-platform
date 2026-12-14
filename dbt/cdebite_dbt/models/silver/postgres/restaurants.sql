

{{ config(materialized='table', schema='silver') }}

WITH source AS (

    SELECT *
    FROM {{ source('postgres', 'postgres_restaurants') }}

),

cleaned AS (
    SELECT
        CAST(restaurant_id AS STRING) AS restaurant_id,
        TRIM(restaurant_name) AS restaurant_name,
        INITCAP(TRIM(cuisine_type)) AS cuisine_type,
        INITCAP(TRIM(city)) AS city,
        TRIM(street_address) AS street_address,
        CAST(latitude AS DOUBLE) AS latitude,
        CAST(longitude AS DOUBLE) AS longitude,
        CAST(avg_prep_time_mins AS INT) AS avg_prep_time_mins,
        CAST(is_active AS BOOLEAN) AS is_active,
        CAST(created_at AS TIMESTAMP) AS created_at,
        CAST(updated_at AS TIMESTAMP) AS updated_at,
        source

    FROM source

)

SELECT *
FROM cleaned
WHERE restaurant_id IS NOT NULL
