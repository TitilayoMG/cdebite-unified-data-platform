
{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('postgres', 'postgres_order_items') }}

),

cleaned AS (

    SELECT
        CAST(order_item_id AS STRING) AS order_item_id,
        CAST(order_id AS STRING) AS order_id,
        TRIM(item_name) AS item_name,
        INITCAP(TRIM(item_category)) AS item_category,
        CAST(quantity AS INT) AS quantity,
        CAST(unit_price AS DECIMAL(12,2)) AS unit_price,
        CAST(line_total AS DECIMAL(12,2)) AS line_total,
        CAST(created_at AS TIMESTAMP) AS created_at,
        source

    FROM source

)

SELECT *
FROM cleaned
WHERE order_item_id IS NOT NULL
