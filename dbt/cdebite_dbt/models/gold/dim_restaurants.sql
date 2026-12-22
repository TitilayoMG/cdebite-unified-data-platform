
{{ config(materialized='table', schema='gold') }}

SELECT
    restaurant_id,
    restaurant_name,
    cuisine_type,
    city,
    street_address,
    latitude,
    longitude,
    avg_prep_time_mins,
    is_active,
    created_at,
    updated_at
FROM {{ ref('restaurants') }}
