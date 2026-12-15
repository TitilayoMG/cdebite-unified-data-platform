

{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('spreadsheets', 'google_support_refunds_disputes') }}

),

cleaned AS (

    SELECT
        TRIM(ticket_id) AS ticket_id,
        UPPER(TRIM(order_id)) AS order_id,
        LOWER(TRIM(reason)) AS reason,
        CAST(refund_amount AS DECIMAL(12,2)) AS refund_amount,
        LOWER(TRIM(status)) AS status,
        CAST(created_at AS TIMESTAMP) AS created_at,
        source

    FROM source

)

SELECT *
FROM cleaned
WHERE ticket_id IS NOT NULL