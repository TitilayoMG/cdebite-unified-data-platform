
{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('postgres', 'postgres_orders') }}

),

cleaned AS (

    SELECT DISTINCT
   
        LOWER(CAST(order_id AS STRING)) AS order_id,
        CAST(user_id AS STRING) AS user_id,
        CAST(restaurant_id AS STRING) AS restaurant_id,
        CAST(delivery_latitude AS DOUBLE) AS delivery_latitude,
        CAST(delivery_longitude AS DOUBLE) AS delivery_longitude,
        CAST(courier_id AS STRING) AS courier_id,
        LOWER(TRIM(promo_code)) AS promo_code,
        LOWER(TRIM(order_status)) AS order_status,
        CAST(subtotal_amount AS DECIMAL(12,2)) AS subtotal_amount,
        CAST(delivery_fee AS DECIMAL(12,2)) AS delivery_fee,
        CAST(discount_amount AS DECIMAL(12,2)) AS discount_amount,
        CAST(total_amount AS DECIMAL(12,2)) AS total_amount,
        CAST(placed_at AS TIMESTAMP) AS placed_at,
        CAST(preparing_at AS TIMESTAMP) AS preparing_at,
        CAST(picked_up_at AS TIMESTAMP) AS picked_up_at,
        CAST(delivered_at AS TIMESTAMP) AS delivered_at,
        CAST(cancelled_at AS TIMESTAMP) AS cancelled_at,
        CAST(updated_at AS TIMESTAMP) AS updated_at

    FROM source

)

SELECT *
FROM cleaned
WHERE order_id IS NOT NULL
