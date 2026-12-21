{{ config(materialized='table', schema='intermediate', tags=['delivery', 'intermediate']) }}

-- Grain: one row per order_id. Inputs are the five named Silver dbt models.
-- Pings are matched by BOTH order_id and courier_id and rolled up before joining.
with orders_ranked as (
    select
        o.*,
        row_number() over (
            partition by o.order_id
            order by o.updated_at desc nulls last, o.placed_at desc nulls last
        ) as rn
    from {{ ref('orders') }} as o
    where o.order_id is not null
),

orders_one as (
    select * from orders_ranked
    where rn = 1
),

restaurants_ranked as (
    select
        r.restaurant_id,
        r.restaurant_name,
        r.city as restaurant_city,
        r.latitude as restaurant_latitude,
        r.longitude as restaurant_longitude,
        r.avg_prep_time_mins,
        row_number() over (
            partition by r.restaurant_id
            order by r.updated_at desc nulls last, r.created_at desc nulls last
        ) as rn
    from {{ ref('restaurants') }} as r
),

restaurants_one as (
    select * from restaurants_ranked
    where rn = 1
),

couriers_ranked as (
    select
        c.courier_id,
        c.city as courier_city,
        c.vehicle_type as courier_vehicle_type,
        row_number() over (
            partition by c.courier_id
            order by c.created_at desc nulls last, c.vehicle_type desc
        ) as rn
    from {{ ref('couriers') }} as c
),

couriers_one as (
    select * from couriers_ranked
    where rn = 1
),

shifts_ranked as (
    select
        o.order_id,
        s.shift_id,
        s.shift_start_ts,
        s.shift_end_ts,
        s.vehicle_type as shift_vehicle_type,
        row_number() over (
            partition by o.order_id
            order by s.shift_start_ts desc nulls last, s.shift_id desc
        ) as rn
    from orders_one as o
    left join {{ ref('courier_shifts_incentives') }} as s
        on
            o.courier_id = s.courier_id
            and coalesce(o.picked_up_at, o.placed_at) >= s.shift_start_ts
            and coalesce(o.picked_up_at, o.placed_at) < s.shift_end_ts
),

shifts_one as (
    select * from shifts_ranked
    where rn = 1
),

-- Only include GPS pings associated with the assigned courier and an order's
-- observed lifecycle. The Silver GPS model already deduplicates by ping_id.
matched_pings as (
    select
        o.order_id,
        p.ping_id,
        p.ping_timestamp,
        p.received_at,
        p.speed_kmh,
        p.accuracy_m,
        p.courier_status
    from orders_one as o
    inner join {{ ref('driver_gps_pings') }} as p
        on
            o.order_id = lower(trim(p.order_id))
            and o.courier_id = p.courier_id
            and o.placed_at <= p.ping_timestamp
            and p.ping_timestamp <= coalesce(o.delivered_at, o.cancelled_at, o.updated_at)
),

gps_by_order as (
    select
        order_id,
        count(*) as gps_ping_count,
        min(ping_timestamp) as first_gps_ping_at,
        max(ping_timestamp) as last_gps_ping_at,
        avg(cast(speed_kmh as double)) as avg_reported_gps_speed_kmh,
        max(speed_kmh) as max_reported_gps_speed_kmh,
        avg(cast(accuracy_m as double)) as avg_gps_accuracy_m,
        sum(case when speed_kmh is not null then 1 else 0 end) as gps_speed_sample_count
    from matched_pings
    group by order_id
)

select
    o.order_id,
    o.user_id,
    o.restaurant_id,
    o.courier_id,
    o.order_status,
    o.placed_at,
    o.preparing_at,
    o.picked_up_at,
    o.delivered_at,
    o.cancelled_at,
    o.updated_at as order_updated_at,
    o.delivery_latitude,
    o.delivery_longitude,
    r.restaurant_name,
    r.restaurant_city,
    r.restaurant_latitude,
    r.restaurant_longitude,
    r.avg_prep_time_mins,
    c.courier_city,
    c.courier_vehicle_type,
    s.shift_id,
    s.shift_start_ts,
    s.shift_end_ts,
    s.shift_vehicle_type,
    coalesce(g.gps_ping_count, 0) as gps_ping_count,
    g.first_gps_ping_at,
    g.last_gps_ping_at,
    g.avg_reported_gps_speed_kmh,
    g.max_reported_gps_speed_kmh,
    g.avg_gps_accuracy_m,
    coalesce(g.gps_speed_sample_count, 0) as gps_speed_sample_count
from orders_one as o
left join restaurants_one as r on o.restaurant_id = r.restaurant_id and r.rn = 1
left join couriers_one as c on o.courier_id = c.courier_id and c.rn = 1
left join shifts_one as s on o.order_id = s.order_id
left join gps_by_order as g on o.order_id = g.order_id
