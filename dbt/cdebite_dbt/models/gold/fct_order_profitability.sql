{{ config(materialized='table', schema='gold', tags=['finance', 'gold']) }}

-- Grain: one row per order_id, inherited from int_order_profitability.
-- Profit calculation is a contribution estimate, NOT fully allocated net profit.
-- Assumptions: commission_pct is stored as 0-100 (e.g. 15 = 15%).
-- Restaurant commission base = subtotal_amount; customer discount and finalized
-- refunds are treated as platform-borne. Validate these business rules.
with source_orders as (
    select * from {{ ref('int_order_profitability') }}
),

components as (
    select
        order_id,
        user_id,
        restaurant_id,
        courier_id,
        restaurant_name,
        restaurant_city,
        order_status,
        placed_at,
        delivered_at,
        cast(placed_at as date) as order_date,
        subtotal_amount,
        delivery_fee,
        discount_amount,
        total_amount,
        successful_payment_amount,
        successful_payment_count,
        failed_payment_count,
        payment_attempt_count,
        approved_refund_amount,
        pending_refund_amount,
        approved_refund_count,
        pending_refund_count
            as support_ticket_count,
        contract_id,
        commission_pct,
        shift_id,
        base_hourly_rate,
        peak_bonus_per_order,
        case when delivered_at is not null then 1 else 0 end as is_delivered,
        case when contract_id is not null then 1 else 0 end as has_matching_contract,
        case when shift_id is not null then 1 else 0 end as has_matching_courier_shift,
        case
            when commission_pct is not null and subtotal_amount is not null
                then cast(round(subtotal_amount * commission_pct / 100, 2) as decimal(18, 2))
        end as restaurant_commission_amount,
        case
            when delivered_at is not null and shift_id is not null
                then cast(coalesce(peak_bonus_per_order, 0) as decimal(18, 2))
            when delivered_at is not null and courier_id is not null
                then null  -- Shift missing: incentive cost cannot be confirmed.
            else cast(0 as decimal(18, 2))
        end as courier_peak_bonus_cost
    from source_orders
),

profit_calculation as (
    select
        *,
        case
            when restaurant_commission_amount is not null
                then cast(
                    restaurant_commission_amount + coalesce(delivery_fee, 0)
                    as decimal(18, 2)
                )
        end as gross_platform_revenue,
        cast(coalesce(discount_amount, 0) as decimal(18, 2)) as platform_discount_cost,
        cast(coalesce(approved_refund_amount, 0) as decimal(18, 2)) as finalized_refund_cost
    from components
)

select
    order_id,
    order_date,
    placed_at,
    delivered_at,
    order_status,
    is_delivered,
    user_id,
    restaurant_id,
    restaurant_name,
    restaurant_city,
    courier_id,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    successful_payment_amount,
    successful_payment_count,
    payment_attempt_count,
    support_ticket_count,
    finalized_refund_cost,
    contract_id,
    commission_pct,
    has_matching_contract,
    restaurant_commission_amount,
    shift_id,
    has_matching_courier_shift,
    base_hourly_rate,
    peak_bonus_per_order,
    courier_peak_bonus_cost,
    gross_platform_revenue,
    platform_discount_cost,
    case
        when gross_platform_revenue is not null
            then cast(
                gross_platform_revenue - platform_discount_cost - finalized_refund_cost
                as decimal(18, 2)
            )
    end as net_platform_revenue,
    case
        when gross_platform_revenue is not null and courier_peak_bonus_cost is not null
            then cast(
                gross_platform_revenue - platform_discount_cost
                - finalized_refund_cost - courier_peak_bonus_cost
                as decimal(18, 2)
            )
    end as contribution_profit_before_base_courier_pay
from profit_calculation
