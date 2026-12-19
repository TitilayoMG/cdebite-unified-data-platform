
{{
    config(
        materialized='table',
        schema='gold'
    )
}}

SELECT *
FROM {{ ref('restaurant_commission_contracts') }}