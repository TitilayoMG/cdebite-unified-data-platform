

{{ config(materialized='table', schema='gold') }}

-- Grain: one row per order_item_id.
-- Join inputs are reduced to one row per key to prevent multiplied item rows.
-- This is a direct Silver-to-Gold mart; an intermediate model is not required.

with items_ranked as (
    select
        i.order_item_id,
        i.order_id,
        i.item_name,
        i.item_category,
        i.quantity,
        i.unit_price,
        i.line_total,
        i.created_at as item_created_at,
        row_number() over (
            partition by i.order_item_id
            order by i.created_at desc nulls last, i.order_id, i.item_name
        ) as rn
    from {{ ref('order_items') }} i
    where i.order_item_id is not null
),
items as (
    select * from items_ranked where rn = 1
),
orders_ranked as (
    select
        o.order_id,
        o.user_id,
        o.restaurant_id,
        o.courier_id,
        o.order_status,
        o.placed_at,
        o.delivered_at,
        o.cancelled_at,
        row_number() over (
            partition by o.order_id
            order by o.updated_at desc nulls last, o.placed_at desc nulls last
        ) as rn
    from {{ ref('orders') }} o
    where o.order_id is not null
),
orders_one as (
    select * from orders_ranked where rn = 1
),
restaurants_ranked as (
    select
        r.restaurant_id,
        r.restaurant_name,
        r.cuisine_type,
        r.city as restaurant_city,
        row_number() over (
            partition by r.restaurant_id
            order by r.updated_at desc nulls last, r.created_at desc nulls last
        ) as rn
    from {{ ref('restaurants') }} r
    where r.restaurant_id is not null
),
restaurants_one as (
    select * from restaurants_ranked where rn = 1
)
select
    i.order_item_id,
    i.order_id,
    o.user_id,
    o.restaurant_id,
    o.courier_id,
    o.order_status,
    o.placed_at,
    cast(o.placed_at as date) as order_date,
    o.delivered_at,
    o.cancelled_at,
    r.restaurant_name,
    r.cuisine_type,
    r.restaurant_city,
    i.item_name,
    i.item_category,
    i.quantity,
    i.unit_price,
    i.line_total,
    i.item_created_at,
    case when o.order_id is not null then 1 else 0 end as has_matching_order,
    case when r.restaurant_id is not null then 1 else 0 end as has_matching_restaurant
from items i
left join orders_one o
    on i.order_id = o.order_id
left join restaurants_one r
    on o.restaurant_id = r.restaurant_id
