

{{ config(materialized='table', schema='silver') }}

WITH source AS (

    SELECT *
    FROM {{ source('postgres', 'postgres_users') }}

),

cleaned AS (

    SELECT
        CAST(user_id AS STRING) AS user_id,
        TRIM(full_name) AS full_name,
        LOWER(TRIM(email)) AS email,
        TRIM(phone_number) AS phone_number,
        INITCAP(TRIM(city)) AS city,
        CAST(signup_at AS TIMESTAMP) AS signup_at,
        LOWER(TRIM(account_status)) AS account_status,
        CAST(updated_at AS TIMESTAMP) AS updated_at,
        source

    FROM source

)

SELECT *
FROM cleaned
WHERE user_id IS NOT NULL