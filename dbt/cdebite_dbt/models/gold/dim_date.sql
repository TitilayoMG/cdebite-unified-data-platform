


{{ config(materialized='table') }}

WITH date_bounds AS (

    SELECT
        MIN(TO_DATE(placed_at)) AS min_date,
        MAX(TO_DATE(placed_at)) AS max_date
    FROM {{ ref('orders') }}

),

date_spine AS (

    SELECT
        EXPLODE(
            SEQUENCE(
                min_date,
                max_date,
                INTERVAL 1 DAY
            )
        ) AS full_date
    FROM date_bounds
    WHERE min_date IS NOT NULL
      AND max_date IS NOT NULL

)

SELECT
    CAST(DATE_FORMAT(full_date, 'yyyyMMdd') AS INT) AS date_key,
    full_date,
    DAY(full_date) AS day_of_month,
    DAYOFWEEK(full_date) AS day_of_week,
    DATE_FORMAT(full_date, 'EEEE') AS day_name,
    WEEKOFYEAR(full_date) AS week_of_year,
    MONTH(full_date) AS month_number,
    DATE_FORMAT(full_date, 'MMMM') AS month_name,
    QUARTER(full_date) AS quarter_number,
    YEAR(full_date) AS year,
    CASE
        WHEN DAYOFWEEK(full_date) IN (1, 7) THEN TRUE
        ELSE FALSE
    END AS is_weekend,
    CASE
        WHEN DAY(full_date) = 1 THEN TRUE
        ELSE FALSE
    END AS is_month_start,
    LAST_DAY(full_date) AS month_end_date

FROM date_spine
