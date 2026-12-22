

{{ config(materialized='table', schema='gold') }}

-- Grain: one row per shift_id.
-- Scheduled duration and compensation are estimates; no attendance or actual
-- pay ledger was provided. No actual earnings or utilization is asserted.
with base as (
    select * from {{ ref('int_courier_shift_performance') }}
),
shift_metrics as (
    select *,
        case when shift_start_ts is not null and shift_end_ts >= shift_start_ts
             then (unix_timestamp(shift_end_ts) - unix_timestamp(shift_start_ts)) / 3600.0
             else null end as scheduled_shift_hours
    from base
)
select
    shift_id,
    courier_id,
    cast(shift_start_ts as date) as shift_date,
    shift_start_ts,
    shift_end_ts,
    shift_city,
    shift_vehicle_type,
    courier_city,
    courier_vehicle_type,
    has_courier_record,
    base_hourly_rate,
    peak_bonus_per_order,
    scheduled_shift_hours,
    case when scheduled_shift_hours is not null then 1 else 0 end as has_valid_shift_schedule,
    assigned_order_count,
    picked_up_order_count,
    delivered_order_count,
    cancelled_order_count,
    case when assigned_order_count > 0
         then cast(delivered_order_count as double) / assigned_order_count
         else null end as delivery_completion_rate,
    case when scheduled_shift_hours > 0
         then delivered_order_count / scheduled_shift_hours
         else null end as deliveries_per_scheduled_hour,
    case when valid_pickup_to_delivery_count > 0
         then total_pickup_to_delivery_minutes / valid_pickup_to_delivery_count
         else null end as avg_pickup_to_delivery_minutes,
    case when valid_order_to_delivery_count > 0
         then total_order_to_delivery_minutes / valid_order_to_delivery_count
         else null end as avg_order_to_delivery_minutes,
    case when scheduled_shift_hours is not null and base_hourly_rate is not null
         then cast(round(scheduled_shift_hours * base_hourly_rate, 2) as decimal(18, 2))
         else null end as estimated_scheduled_base_pay,
    case when peak_bonus_per_order is not null
         then cast(round(delivered_order_count * peak_bonus_per_order, 2) as decimal(18, 2))
         else null end as estimated_delivery_peak_bonus,
    case when scheduled_shift_hours is not null
              and base_hourly_rate is not null
              and peak_bonus_per_order is not null
         then cast(round(scheduled_shift_hours * base_hourly_rate
                         + delivered_order_count * peak_bonus_per_order, 2) as decimal(18, 2))
         else null end as estimated_total_shift_pay,
    first_assigned_order_at,
    last_assigned_delivery_at
from shift_metrics
