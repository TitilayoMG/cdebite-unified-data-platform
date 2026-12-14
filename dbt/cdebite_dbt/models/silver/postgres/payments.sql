


{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('postgres', 'postgres_payments') }}

),

cleaned AS (

    SELECT
        CAST(payment_id AS STRING) AS payment_id,
        CAST(order_id AS STRING) AS order_id,
        LOWER(TRIM(payment_method)) AS payment_method,
        LOWER(TRIM(payment_status)) AS payment_status,
        CAST(amount AS DECIMAL(12,2)) AS amount,
        UPPER(TRIM(currency)) AS currency,
        TRIM(provider_txn_ref) AS provider_txn_ref,
        CAST(attempt_number AS INT) AS attempt_number,
        CAST(created_at AS TIMESTAMP) AS created_at,
        CAST(updated_at AS TIMESTAMP) AS updated_at,
        source

    FROM source

)

SELECT *
FROM cleaned
WHERE payment_id IS NOT NULL
