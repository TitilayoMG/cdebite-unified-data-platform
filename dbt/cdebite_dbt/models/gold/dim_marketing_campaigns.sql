
{{
    config(
        materialized='table',
        schema='gold'
    )
}}

SELECT *
FROM {{ ref('marketing_campaigns_promos') }}