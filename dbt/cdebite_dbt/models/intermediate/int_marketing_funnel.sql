
--  grain: one row per user session.
{{ config(materialized='view', schema='intermediate') }}

WITH events AS (
    SELECT *
    FROM {{ ref('app_events') }}
),

users AS (
    SELECT *
    FROM {{ ref('users') }}
),

orders AS (
    SELECT *
    FROM {{ ref('orders') }}
),

promotions AS (
    SELECT *
    FROM {{ ref('marketing_campaigns_promos') }}
),

-- Aggregate clickstream events to one row per session
session_events AS (
    SELECT
        session_id,
        user_id,
        MAX(restaurant_id) AS restaurant_id,
        MIN(event_timestamp) AS session_started_at,
        MAX(event_timestamp) AS session_last_event_at,
        COUNT(*) AS total_events,

        MAX(CASE
            WHEN event_name LIKE '%restaurant_viewed%'
              OR event_name LIKE '%app_opened%'
            THEN 1 ELSE 0
        END) AS viewed_restaurant,

        MAX(CASE
            WHEN event_name LIKE '%item_added%'
            THEN 1 ELSE 0
        END) AS added_to_cart,

        MAX(CASE
            WHEN event_name LIKE '%checkout_started%'
            THEN 1 ELSE 0
        END) AS started_checkout,

        MAX(CASE
            WHEN event_name LIKE '%order_placed%'
              OR event_name LIKE '%order_completed%'
            THEN 1 ELSE 0
        END) AS placed_order,

        MAX(device_platform) AS device_platform,
        MAX(app_version) AS app_version,
        MAX(city) AS event_city,
        MAX(promo_code) AS event_promo_code

    FROM events
    WHERE session_id IS NOT NULL
    GROUP BY session_id, user_id
),

-- Associate orders with sessions using order_id from app_events
session_order_mapping AS (
    SELECT DISTINCT
        session_id,
        user_id,
        order_id
    FROM events
    WHERE session_id IS NOT NULL
      AND order_id IS NOT NULL
),

-- Aggregate order information at session grain
session_orders AS (
    SELECT
        mapping.session_id,
        COUNT(DISTINCT orders.order_id) AS total_orders,
        SUM(orders.subtotal_amount) AS total_subtotal,
        SUM(orders.discount_amount) AS total_discount,
        SUM(orders.total_amount) AS total_order_amount,
        MIN(orders.placed_at) AS first_order_at,
        MAX(orders.placed_at) AS last_order_at,
        MAX(orders.promo_code) AS order_promo_code

    FROM session_order_mapping AS mapping
    INNER JOIN orders
        ON mapping.order_id = orders.order_id
    GROUP BY mapping.session_id
),

-- Add customer information
session_customers AS (
    SELECT
        events.*,
        users.city AS user_city,
        users.signup_at,
        users.account_status
    FROM session_events AS events
    LEFT JOIN users
        ON events.user_id = users.user_id
),

-- Match the applicable promotion
promotion_matches AS (
    SELECT
        sessions.session_id,
        promotions.campaign_promo_id,
        promotions.campaign_name,
        promotions.discount_type,
        promotions.discount_value,
        promotions.min_order_subtotal,
        ROW_NUMBER() OVER (
            PARTITION BY sessions.session_id
            ORDER BY promotions.start_date DESC
        ) AS promo_rank

    FROM session_customers AS sessions
    LEFT JOIN session_orders AS orders
        ON sessions.session_id = orders.session_id
    LEFT JOIN promotions
        ON COALESCE(
            orders.order_promo_code,
            sessions.event_promo_code
        ) = promotions.promo_code
        AND CAST(COALESCE(
            orders.first_order_at,
            sessions.session_started_at
        ) AS DATE) BETWEEN promotions.start_date AND promotions.end_date
        AND (
            UPPER(promotions.target_city) = 'ALL'
            OR LOWER(promotions.target_city) = LOWER(
                COALESCE(sessions.user_city, sessions.event_city)
            )
        )
)

SELECT
    sessions.session_id,
    sessions.user_id,
    sessions.restaurant_id,

    COALESCE(sessions.user_city, sessions.event_city) AS city,
    sessions.signup_at,
    sessions.account_status,

    sessions.session_started_at,
    sessions.session_last_event_at,
    sessions.total_events,

    sessions.device_platform,
    sessions.app_version,

    sessions.viewed_restaurant,
    sessions.added_to_cart,
    sessions.started_checkout,
    sessions.placed_order,

    COALESCE(orders.total_orders, 0) AS total_orders,
    COALESCE(orders.total_subtotal, 0) AS total_subtotal,
    COALESCE(orders.total_discount, 0) AS total_discount,
    COALESCE(orders.total_order_amount, 0) AS total_order_amount,

    orders.first_order_at,
    orders.last_order_at,

    COALESCE(
        orders.order_promo_code,
        sessions.event_promo_code
    ) AS promo_code,

    promotions.campaign_promo_id,
    promotions.campaign_name,
    promotions.discount_type,
    promotions.discount_value,
    promotions.min_order_subtotal,

    CASE
        WHEN COALESCE(orders.total_orders, 0) > 0 THEN TRUE
        ELSE FALSE
    END AS is_converted,

    CASE
        WHEN COALESCE(orders.total_orders, 0) = 0 THEN TRUE
        ELSE FALSE
    END AS is_abandoned

FROM session_customers AS sessions

LEFT JOIN session_orders AS orders
    ON sessions.session_id = orders.session_id

LEFT JOIN promotion_matches AS promotions
    ON sessions.session_id = promotions.session_id
    AND promotions.promo_rank = 1