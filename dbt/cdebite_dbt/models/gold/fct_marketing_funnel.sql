
-- one row per session_id

{{ config(materialized='table', schema='gold') }}

SELECT
    session_id,
    user_id,
    restaurant_id,
    city,

    signup_at,
    account_status,

    session_started_at,
    session_last_event_at,
    total_events,

    device_platform,
    app_version,

    viewed_restaurant,
    added_to_cart,
    started_checkout,
    placed_order,

    total_orders,
    total_subtotal,
    total_discount,
    total_order_amount,

    first_order_at,
    last_order_at,

    promo_code,
    campaign_promo_id,
    campaign_name,
    discount_type,
    discount_value,
    min_order_subtotal,

    is_converted,
    is_abandoned

FROM {{ ref('int_marketing_funnel') }}