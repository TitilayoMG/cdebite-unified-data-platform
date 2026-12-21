{{ config(materialized='table', schema='intermediate', tags=['finance', 'intermediate']) }}

-- Grain: one row per order_id.
-- Assumes the six Silver models below exist with these dbt model names.
with orders_ranked as (
    select
        o.*,
        row_number() over (
            partition by o.order_id
            order by o.updated_at desc nulls last, o.placed_at desc nulls last
        ) as order_rn
    from {{ ref('orders') }} as o
    where o.order_id is not null
),

orders_one as (
    select * from orders_ranked
    where order_rn = 1
),


restaurants_ranked as (
    select
        r.restaurant_id,
        r.restaurant_name,
        r.city as restaurant_city,
        r.cuisine_type,
        r.avg_prep_time_mins,
        row_number() over (
            partition by r.restaurant_id
            order by r.updated_at desc nulls last, r.created_at desc nulls last
        ) as restaurant_rn
    from {{ ref('restaurants') }} as r
),

restaurants_one as (
    select * from restaurants_ranked
    where restaurant_rn = 1
),


-- Multiple payment attempts can exist per order. Aggregate before joining.
-- Adjust successful statuses to those actually used by your payment provider.
payments_by_order as (
    select
        p.order_id,
        count(*) as payment_attempt_count,
        sum(case
            when p.payment_status = 'succeeded'
                then coalesce(p.amount, 0)
            else 0
        end) as successful_payment_amount,
        sum(case
            when p.payment_status = 'succeeded'
                then 1
            else 0
        end) as successful_payment_count,
        sum(case
            when p.payment_status = 'failed'
                then 1
            else 0
        end) as failed_payment_count,
        max(p.created_at) as last_payment_at

    from {{ ref('payments') }} as p
    where p.order_id is not null
    group by p.order_id
),


-- Multiple support tickets can exist per order. Count only finalized refunds
-- in refunded_amount; adjust statuses to match your ticket lifecycle.
refunds_by_order as (
    select
        s.order_id,
        count(*) as support_ticket_count,
        sum(case
            when s.status = 'approved'
                then coalesce(s.refund_amount, 0)
            else 0
        end) as approved_refund_amount,
        sum(case
            when s.status = 'pending'
                then coalesce(s.refund_amount, 0)
            else 0
        end) as pending_refund_amount,
        sum(case
            when s.status = 'approved'
                then 1
            else 0
        end) as approved_refund_count,
        sum(case
            when s.status = 'pending'
                then 1
            else 0
        end) as pending_refund_count
    from {{ ref('support_refunds_disputes') }} as s
    where s.order_id is not null
    group by s.order_id
),


-- Select the contract effective on the order date. If overlapping records
-- exist, the latest effective start wins (deterministic compatibility rule).
contracts_ranked as (
    select
        o.order_id,
        c.contract_id,
        c.commission_pct,
        c.onboarding_fee,
        c.effective_from as contract_effective_from,
        c.effective_to as contract_effective_to,
        row_number() over (
            partition by o.order_id
            order by c.effective_from desc nulls last, c.contract_id desc
        ) as contract_rn
    from orders_one as o
    left join {{ ref('restaurant_commission_contracts') }} as c
        on
            o.restaurant_id = c.restaurant_id
            and cast(o.placed_at as date) >= c.effective_from
            and (c.effective_to is null or cast(o.placed_at as date) <= c.effective_to)
),

contracts_one as (
    select * from contracts_ranked
    where contract_rn = 1
),


-- Use pickup time where known, otherwise placement time. Select one matching
-- shift per order to prevent incentive rates from multiplying order rows.
shifts_ranked as (
    select
        o.order_id,
        sh.shift_id,
        sh.vehicle_type,
        sh.base_hourly_rate,
        sh.peak_bonus_per_order,
        sh.shift_start_ts,
        sh.shift_end_ts,
        row_number() over (
            partition by o.order_id
            order by sh.shift_start_ts desc nulls last, sh.shift_id desc
        ) as shift_rn
    from orders_one as o
    left join {{ ref('courier_shifts_incentives') }} as sh
        on
            o.courier_id = sh.courier_id
            and coalesce(o.picked_up_at, o.placed_at) >= sh.shift_start_ts
            and coalesce(o.picked_up_at, o.placed_at) < sh.shift_end_ts
),

shifts_one as (
    select * from shifts_ranked
    where shift_rn = 1
)

select
    o.order_id,
    o.user_id,
    o.restaurant_id,
    o.courier_id,
    o.order_status,
    o.promo_code,
    o.placed_at,
    o.preparing_at,
    o.picked_up_at,
    o.delivered_at,
    o.cancelled_at,
    o.updated_at as order_updated_at,
    o.subtotal_amount,
    o.delivery_fee,
    o.discount_amount,
    o.total_amount,
    o.delivery_latitude,
    o.delivery_longitude,
    r.restaurant_name,
    r.restaurant_city,
    r.cuisine_type,
    r.avg_prep_time_mins,
    p.payment_attempt_count,
    p.successful_payment_count,
    p.successful_payment_amount,
    p.failed_payment_count,
    p.last_payment_at,
    rf.support_ticket_count,
    rf.approved_refund_amount,
    rf.pending_refund_amount,
    rf.approved_refund_count,
    rf.pending_refund_count,
    c.contract_id,
    c.commission_pct,
    c.onboarding_fee,
    c.contract_effective_from,
    c.contract_effective_to,
    sh.shift_id,
    sh.vehicle_type,
    sh.base_hourly_rate,
    sh.peak_bonus_per_order,
    sh.shift_start_ts,
    sh.shift_end_ts
from orders_one as o
left join restaurants_one as r
    on o.restaurant_id = r.restaurant_id and r.restaurant_rn = 1
left join payments_by_order as p on o.order_id = p.order_id
left join refunds_by_order as rf on o.order_id = rf.order_id
left join contracts_one as c on o.order_id = c.order_id
left join shifts_one as sh on o.order_id = sh.order_id
