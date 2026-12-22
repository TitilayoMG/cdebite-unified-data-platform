{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('Telemetry_events', 'events_app_events') }}

),

cleaned AS (

    SELECT DISTINCT
        -- Identifiers
        CAST(event_id AS STRING) AS event_id,
        CAST(session_id AS STRING) AS session_id,
        CAST(user_id AS STRING) AS user_id,
        LOWER(CAST(order_id AS STRING)) AS order_id,
        CAST(restaurant_id AS STRING) AS restaurant_id,

        -- Event information
        LOWER(TRIM(event_name)) AS event_name,
        CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,

        -- Ingestion information
        CAST(ingested_at AS TIMESTAMP) AS ingested_at,
        -- CAST(load_time AS TIMESTAMP) AS load_time,

        -- Application information
        LOWER(TRIM(device_platform)) AS device_platform,
        TRIM(app_version) AS app_version,
        TRIM(city) AS city,
        TRIM(promo_code) AS promo_code,

        -- Event metadata
        -- event_properties,
        CAST(GET_JSON_OBJECT(event_properties, '$.cart_value') AS DECIMAL(10, 2)) AS cart_value,
        CAST(GET_JSON_OBJECT(event_properties, '$.item_count') AS INT) AS item_count,

        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY ingested_at DESC
        ) AS row_num

    FROM source
    WHERE event_id IS NOT NULL
)


SELECT * EXCEPT (row_num)
FROM cleaned
WHERE row_num = 1
