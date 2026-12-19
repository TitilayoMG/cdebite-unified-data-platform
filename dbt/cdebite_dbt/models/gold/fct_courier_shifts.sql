

{{
    config(
        materialized='table',
        schema='gold'
    )
}}

SELECT *
FROM {{ ref('courier_shifts_incentives') }}