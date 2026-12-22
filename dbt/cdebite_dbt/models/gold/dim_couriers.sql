


{{ config(materialized='table', schema='gold') }}

SELECT
    courier_id,
    full_name,
    phone_number,
    city,
    vehicle_type,
    created_at
FROM {{ ref('couriers') }}
