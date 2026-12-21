{{ config(materialized='table', schema='gold', tags=['delivery', 'gold']) }}

-- Grain: one row per order. No on-time/SLA measure is possible without a promised
-- delivery deadline. Air distance is NOT routed or GPS-traveled distance.
with base as (
    select * from {{ ref('int_delivery_performance') }}
),

metrics as (
    select
        order_id,
        cast(placed_at as date) as order_date,
        user_id,
        restaurant_id,
        restaurant_name,
        restaurant_city,
        courier_id,
        courier_city,
        courier_vehicle_type,
        shift_id,
        order_status,
        placed_at,
        preparing_at,
        picked_up_at,
        delivered_at,
        cancelled_at,
        avg_prep_time_mins,
        gps_ping_count,
        gps_speed_sample_count,
        first_gps_ping_at,
        last_gps_ping_at,
        avg_reported_gps_speed_kmh,
        max_reported_gps_speed_kmh,
        avg_gps_accuracy_m,
        case when delivered_at is not null then 1 else 0 end as is_delivered,
        case when cancelled_at is not null then 1 else 0 end as is_cancelled,
        case when shift_id is not null then 1 else 0 end as has_matching_shift,
        case when gps_ping_count > 0 then 1 else 0 end as has_gps_tracking,
        case
            when preparing_at >= placed_at
                then (unix_timestamp(preparing_at) - unix_timestamp(placed_at)) / 60.0
        end as time_to_preparing_minutes,
        case
            when picked_up_at >= preparing_at
                then (unix_timestamp(picked_up_at) - unix_timestamp(preparing_at)) / 60.0
        end as preparing_to_pickup_minutes,
        case
            when picked_up_at >= placed_at
                then (unix_timestamp(picked_up_at) - unix_timestamp(placed_at)) / 60.0
        end as order_to_pickup_minutes,
        case
            when delivered_at >= picked_up_at
                then (unix_timestamp(delivered_at) - unix_timestamp(picked_up_at)) / 60.0
        end as pickup_to_delivery_minutes,
        case
            when delivered_at >= placed_at
                then (unix_timestamp(delivered_at) - unix_timestamp(placed_at)) / 60.0
        end as order_to_delivery_minutes,
        case
            when cancelled_at >= placed_at
                then (unix_timestamp(cancelled_at) - unix_timestamp(placed_at)) / 60.0
        end as time_to_cancellation_minutes,
        case
            when last_gps_ping_at >= first_gps_ping_at
                then (unix_timestamp(last_gps_ping_at) - unix_timestamp(first_gps_ping_at)) / 60.0
        end as gps_tracking_span_minutes,
        case
            when
                restaurant_latitude between -90 and 90
                and delivery_latitude between -90 and 90
                and restaurant_longitude between -180 and 180
                and delivery_longitude between -180 and 180
                then 6371.0088 * 2 * asin(least(1.0, sqrt(
                    power(sin(radians(cast(delivery_latitude as double) - cast(restaurant_latitude as double)) / 2), 2)
                    + cos(radians(cast(restaurant_latitude as double)))
                    * cos(radians(cast(delivery_latitude as double)))
                    * power(
                        sin(radians(cast(delivery_longitude as double) - cast(restaurant_longitude as double)) / 2), 2
                    )
                )))
        end as restaurant_to_customer_air_km,
        case
            when
                (preparing_at is not null and preparing_at < placed_at)
                or (picked_up_at is not null and placed_at is not null and picked_up_at < placed_at)
                or (delivered_at is not null and placed_at is not null and delivered_at < placed_at)
                or (delivered_at is not null and picked_up_at is not null and delivered_at < picked_up_at)
                then 1
            else 0
        end as has_invalid_timestamps
    from base
)

select * from metrics
