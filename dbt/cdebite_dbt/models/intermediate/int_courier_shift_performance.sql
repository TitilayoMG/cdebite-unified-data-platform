{{ config(materialized='table', schema='intermediate', tags=['courier', 'intermediate']) }}

-- Grain: one row per shift_id. Orders are assigned to at most one shift.
-- Attribution timestamp: picked_up_at, falling back to placed_at.
with shifts_ranked as (
    select
        s.*,
        row_number() over (
            partition by s.shift_id
            order by
                s.shift_start_ts desc nulls last,
                s.shift_end_ts desc nulls last,
                s.courier_id asc, s.base_hourly_rate desc nulls last
        ) as rn
    from {{ ref('courier_shifts_incentives') }} as s
    where s.shift_id is not null
),

shifts_one as (
    select * from shifts_ranked
    where rn = 1
),

couriers_ranked as (
    select
        c.courier_id,
        c.city as courier_city,
        c.vehicle_type as courier_vehicle_type,
        c.created_at as courier_created_at,
        row_number() over (
            partition by c.courier_id
            order by c.created_at desc nulls last, c.full_name asc
        ) as rn
    from {{ ref('couriers') }} as c
    where c.courier_id is not null
),

couriers_one as (
    select * from couriers_ranked
    where rn = 1
),

orders_ranked as (
    select
        o.order_id,
        o.courier_id,
        o.order_status,
        o.placed_at,
        o.picked_up_at,
        o.delivered_at,
        o.cancelled_at,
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

-- For overlapping shifts choose the latest starting eligible shift.
assignment_candidates as (
    select
        o.order_id,
        o.order_status,
        o.placed_at,
        o.picked_up_at,
        o.delivered_at,
        o.cancelled_at,
        s.shift_id,
        row_number() over (
            partition by o.order_id
            order by s.shift_start_ts desc nulls last, s.shift_id asc
        ) as rn
    from orders_one as o
    inner join shifts_one as s
        on
            o.courier_id = s.courier_id
            and coalesce(o.picked_up_at, o.placed_at) >= s.shift_start_ts
            and coalesce(o.picked_up_at, o.placed_at) < s.shift_end_ts
    where o.courier_id is not null
),

assigned_orders as (
    select * from assignment_candidates
    where rn = 1
),

orders_by_shift as (
    select
        shift_id,
        count(*) as assigned_order_count,
        sum(case when delivered_at is not null then 1 else 0 end) as delivered_order_count,
        sum(case when cancelled_at is not null then 1 else 0 end) as cancelled_order_count,
        sum(case when picked_up_at is not null then 1 else 0 end) as picked_up_order_count,
        sum(case
            when delivered_at >= picked_up_at and picked_up_at is not null
                then 1
            else 0
        end) as valid_pickup_to_delivery_count,
        sum(case
            when delivered_at >= picked_up_at and picked_up_at is not null
                then (unix_timestamp(delivered_at) - unix_timestamp(picked_up_at)) / 60.0
            else 0
        end) as total_pickup_to_delivery_minutes,
        sum(case
            when delivered_at >= placed_at and placed_at is not null
                then 1
            else 0
        end) as valid_order_to_delivery_count,
        sum(case
            when delivered_at >= placed_at and placed_at is not null
                then (unix_timestamp(delivered_at) - unix_timestamp(placed_at)) / 60.0
            else 0
        end) as total_order_to_delivery_minutes,
        min(placed_at) as first_assigned_order_at,
        max(delivered_at) as last_assigned_delivery_at
    from assigned_orders
    group by shift_id
)

select
    s.shift_id,
    s.courier_id,
    s.city as shift_city,
    s.vehicle_type as shift_vehicle_type,
    s.shift_start_ts,
    s.shift_end_ts,
    s.base_hourly_rate,
    s.peak_bonus_per_order,
    c.courier_city,
    c.courier_vehicle_type,
    c.courier_created_at,
    coalesce(a.assigned_order_count, 0) as assigned_order_count,
    coalesce(a.delivered_order_count, 0) as delivered_order_count,
    coalesce(a.cancelled_order_count, 0) as cancelled_order_count,
    coalesce(a.picked_up_order_count, 0) as picked_up_order_count,
    coalesce(a.valid_pickup_to_delivery_count, 0) as valid_pickup_to_delivery_count,
    coalesce(a.total_pickup_to_delivery_minutes, 0) as total_pickup_to_delivery_minutes,
    coalesce(a.valid_order_to_delivery_count, 0) as valid_order_to_delivery_count,
    coalesce(a.total_order_to_delivery_minutes, 0) as total_order_to_delivery_minutes,
    a.first_assigned_order_at,
    a.last_assigned_delivery_at,
    case when c.courier_id is not null then 1 else 0 end as has_courier_record
from shifts_one as s
left join couriers_one as c
    on s.courier_id = c.courier_id
left join orders_by_shift as a
    on s.shift_id = a.shift_id
