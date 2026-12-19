
{{ config(
    materialized='table',
    schema='silver'
) }}

WITH source AS (

    SELECT *
    FROM {{ source('Telemetry_events', 'events_driver_gps_pings') }}

),

cleaned AS (

    SELECT 
        -- Identifiers
        CAST(ping_id AS STRING) AS ping_id,
        CAST(courier_id AS STRING) AS courier_id,
        CAST(order_id AS STRING) AS order_id,

        -- GPS timestamps
        CAST(ping_timestamp AS TIMESTAMP) AS ping_timestamp,
        CAST(received_at AS TIMESTAMP) AS received_at,

        -- Geographic coordinates
        CAST(latitude AS DECIMAL(10,6)) AS latitude,
        CAST(longitude AS DECIMAL(10,6)) AS longitude,

        -- Movement metrics
        CAST(speed_kmh AS DECIMAL(6,2)) AS speed_kmh,
        CAST(heading_deg AS DECIMAL(5,2)) AS heading_deg,
        CAST(accuracy_m AS DECIMAL(6,2)) AS accuracy_m,

        -- Courier information
        LOWER(TRIM(courier_status)) AS courier_status,
        CAST(battery_pct AS INT) AS battery_pct,

        ROW_NUMBER() OVER (
            PARTITION BY ping_id
            ORDER BY received_at DESC
        ) AS row_num

    FROM source

)

SELECT * EXCEPT (row_num)
FROM cleaned
where row_num = 1