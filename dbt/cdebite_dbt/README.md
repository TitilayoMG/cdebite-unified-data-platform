

# CDEBite dbt Transformation Layer

This dbt project turns the raw **bronze** tables in Databricks into clean **silver** models and business-ready **gold** marts. It is the part of the [CDEBite Unified Data Platform](../../README.md) that answers the questions leadership could not answer before.

- **Adapter:** `dbt-databricks`
- **Catalog:** `cdebite` (Unity Catalog)
- **Layers:** bronze (sources) → silver → intermediate → gold
- **Orchestration:** runs as the final `dbt_build` task of the Airflow DAG `cdebite_data_pipeline`, after all three Databricks ingestion jobs succeed.

---

## Table of Contents

1. [How This Solves the Business Problems](#1-how-this-solves-the-business-problems)
2. [Layers and Lineage](#2-layers-and-lineage)
3. [Silver Layer](#3-silver-layer)
4. [Intermediate Layer](#4-intermediate-layer)
5. [Gold Layer](#5-gold-layer)
6. [Testing Strategy](#6-testing-strategy)
7. [Project Structure](#7-project-structure)
8. [Setup and Run](#8-setup-and-run)
9. [Conventions and Linting](#9-conventions-and-linting)
10. [Assumptions and Known Issues](#10-assumptions-and-known-issues)

---

## 1. How This Solves the Business Problems

| Business problem | What was missing | Gold model that solves it | How |
|---|---|---|---|
| **Unclear order profitability** | Payment retries, discounts, commission rates, courier pay and refunds lived in separate systems and sheets. | `fct_order_profitability` | One row per order. Joins orders with aggregated payment attempts, the **commission contract effective on the order date**, the **courier shift active at pickup**, and **approved refunds**. Calculates commission, gross platform revenue, net platform revenue and contribution profit. |
| **Unexplained delivery delays** | No single view of restaurant prep, courier transit, shift coverage and congestion. | `fct_delivery_performance`, `fct_courier_shift_performance` | Splits every order into stages (order → preparing → pickup → delivery) with minutes per stage, by restaurant, city, cuisine and courier. Adds GPS tracking stats and restaurant-to-customer distance. The shift model shows deliveries per hour and completion rate per shift, exposing coverage gaps. |
| **Unverified marketing and funnel performance** | No view of promo effectiveness or app-to-checkout drop-off. | `fct_marketing_funnel` | One row per session with funnel flags (viewed → item added → checkout → order placed), conversion and abandonment, and the matched promo campaign (code, date window and target city). Counting converted sessions per user and promo code separates repeat use from one-time discount use. |
| **Data reliability and reconciliation friction** | Messy sheets, duplicate retries, late partitions, changing contracts. | Silver layer, plus quality flags in gold | Silver standardises text, casing, types and duplicates. Late and re-delivered data is absorbed by deduplication. Contract terms are matched by effective date. Gold exposes `has_matching_*` and `has_invalid_timestamps` flags so mismatches are visible instead of silently dropped. |

Supporting models: `dim_users`, `dim_restaurants`, `dim_couriers`, `dim_date` (conformed dimensions for slicing by city, cuisine, vehicle type and date) and `fct_order_items` (item and category level analysis).

---

## 2. Layers and Lineage

```text
BRONZE (Auto Loader)            SILVER (clean, typed)            INTERMEDIATE                        GOLD (marts)
────────────────────            ─────────────────────            ────────────                        ────────────
postgres_users              ──▶ users                       ──┐
postgres_restaurants        ──▶ restaurants                 ──┤
postgres_orders             ──▶ orders                      ──┼──▶ int_order_profitability       ──▶ fct_order_profitability
postgres_order_items        ──▶ order_items                 ──┤    int_delivery_performance      ──▶ fct_delivery_performance
postgres_couriers           ──▶ couriers                    ──┤    int_courier_shift_performance ──▶ fct_courier_shift_performance
postgres_payments           ──▶ payments                    ──┤    int_marketing_funnel          ──▶ fct_marketing_funnel
events_app_events           ──▶ app_events                  ──┤
events_driver_gps_pings     ──▶ driver_gps_pings            ──┤    (direct silver → gold)        ──▶ fct_order_items
google_courier_shifts_...   ──▶ courier_shifts_incentives   ──┤                                  ──▶ dim_users
google_marketing_...        ──▶ marketing_campaigns_promos  ──┤                                  ──▶ dim_restaurants
google_support_refunds_...  ──▶ support_refunds_disputes    ──┤                                  ──▶ dim_couriers
google_restuarant_...       ──▶ restaurant_commission_...   ──┘                                  ──▶ dim_date
```

| Layer | Schema | Materialization | Purpose |
|---|---|---|---|
| Bronze | `bronze` | Auto Loader tables (outside dbt) | Raw data as extracted. Declared as dbt `sources`. |
| Silver | `silver` | `table` | One cleaned model per source entity. No business logic. |
| Intermediate | `intermediate` | `view` (`table` for courier shifts) | Joins, deduplication and aggregation prepared for the marts. |
| Gold | `gold` | `table` | Business marts with a clear grain. |

Custom schema names are resolved by the macro `macros/generate_schema_name.sql`, so models land in `silver`, `intermediate` and `gold` exactly as configured.

---

## 3. Silver Layer

Silver has **12 models**, one per source entity, in three folders that match the three sources. Each folder has its own `sources.yml`.

| Folder | Source name | Models |
|---|---|---|
| `silver/postgres/` | `postgres` | `users`, `restaurants`, `orders`, `order_items`, `couriers`, `payments` |
| `silver/event_streams/` | `Telemetry_events` | `app_events`, `driver_gps_pings` |
| `silver/spreadsheets/` | `spreadsheets` | `courier_shifts_incentives`, `marketing_campaigns_promos`, `restaurant_commission_contracts`, `support_refunds_disputes` |

### Standard cleaning rules

| Issue from the brief | Silver fix |
|---|---|
| Whitespace and casing noise | `TRIM` everywhere. `LOWER` for statuses, emails, codes and IDs. `INITCAP` for cities, cuisines and categories, so `lisbon `, `LISBON` and `Lisbon` become `Lisbon`. |
| Mixed timestamp and date formats | Explicit `CAST` to `TIMESTAMP` or `DATE`. |
| Everything arrives as text from sheets | Casts to `DECIMAL`, `INT`, `BOOLEAN`, `DOUBLE`. Money is `DECIMAL(12,2)`, never float. |
| Duplicate rows from repeated loads | `SELECT DISTINCT` on business columns. Ingestion metadata (`load_time`, `source`) is deliberately excluded so repeated loads of the same row collapse. |
| Duplicate GPS pings | `ROW_NUMBER()` over `ping_id`, keeping the latest `received_at`. |
| Late-arriving partitions | Full-refresh table builds read all bronze data, so late files are included on the next run. |
| Inconsistent IDs across systems | Order IDs are lowercased and all IDs cast to `STRING` so joins match. |
| Nested JSON | `event_properties` is parsed with `GET_JSON_OBJECT` into `cart_value` and `item_count`. |
| Rows with no key | Models drop rows where the primary key is null (payments, tickets, contracts, campaigns). |

Silver models intentionally keep **all** valid rows. Choosing the "latest version" of a record is done in the intermediate and gold layers (see below).

---

## 4. Intermediate Layer

Intermediate models do the heavy joining. They share three patterns that prevent wrong numbers:

1. **Latest-record selection:** every input is reduced to one row per key with `ROW_NUMBER()` (latest `updated_at`), so changed records are not counted twice.
2. **Aggregate before join:** payments, refunds and GPS pings are aggregated to the order grain before joining, so one order never becomes several rows.
3. **Point-in-time matching:** contracts are matched on the order date, and shifts are matched on pickup time (falling back to placement time). The latest-starting match wins if there is overlap.

| Model | Grain | What it builds |
|---|---|---|
| `int_order_profitability` | order | Order + restaurant + payment attempts and successes + refunds (approved and pending) + effective commission contract + matched courier shift. |
| `int_delivery_performance` | order | Order + restaurant (with coordinates) + courier + shift + GPS ping rollup (matched on both `order_id` and `courier_id`, inside the order lifecycle window). |
| `int_courier_shift_performance` | shift | Shift + courier + orders assigned to the shift, with delivery counts and total delivery minutes. |
| `int_marketing_funnel` | session | Session event flags + user + order outcome + promo campaign match (code, active date and target city). |

---

## 5. Gold Layer

| Model | Type | Grain | Key measures and attributes |
|---|---|---|---|
| `fct_order_profitability` | Fact | 1 row per `order_id` | `restaurant_commission_amount`, `gross_platform_revenue`, `platform_discount_cost`, `finalized_refund_cost`, `courier_peak_bonus_cost`, `net_platform_revenue`, `contribution_profit_before_base_courier_pay`, payment attempt counts |
| `fct_delivery_performance` | Fact | 1 row per `order_id` | `time_to_preparing_minutes`, `preparing_to_pickup_minutes`, `pickup_to_delivery_minutes`, `order_to_delivery_minutes`, `time_to_cancellation_minutes`, GPS stats, `restaurant_to_customer_air_km`, `has_invalid_timestamps` |
| `fct_courier_shift_performance` | Fact | 1 row per `shift_id` | `scheduled_shift_hours`, `delivery_completion_rate`, `deliveries_per_scheduled_hour`, average delivery minutes, `estimated_scheduled_base_pay`, `estimated_total_shift_pay` |
| `fct_marketing_funnel` | Fact | 1 row per `session_id` | Funnel flags, `is_converted`, `is_abandoned`, order totals, promo code and campaign details |
| `fct_order_items` | Fact | 1 row per `order_item_id` | Item, category, quantity, line total, with restaurant and order context |
| `dim_users` | Dimension | `user_id` | Profile, city, signup date, account status |
| `dim_restaurants` | Dimension | `restaurant_id` | Cuisine, city, location, average prep time, active flag |
| `dim_couriers` | Dimension | `courier_id` | City, vehicle type |
| `dim_date` | Dimension | `date_key` | Calendar attributes generated from the first to last order date |

### Profit logic (`fct_order_profitability`)

```text
restaurant_commission_amount = subtotal_amount × commission_pct / 100
gross_platform_revenue       = restaurant_commission_amount + delivery_fee
net_platform_revenue         = gross_platform_revenue − discount_amount − approved_refunds
contribution_profit_before_base_courier_pay
                             = net_platform_revenue − courier_peak_bonus_cost
```

Base courier hourly pay is not allocated per order because no attendance or pay ledger exists. It is available at shift level in `fct_courier_shift_performance`. If no matching contract or shift exists, the related measure is `NULL` rather than guessed, and the `has_matching_contract` and `has_matching_courier_shift` flags show why.

### Delivery delay logic

Each stage duration is only calculated when the timestamps are in a valid order. Rows with impossible sequences (for example delivered before picked up) are flagged with `has_invalid_timestamps = 1` instead of producing negative minutes. No on-time or SLA metric exists because the source has no promised delivery time. Distance is straight-line, not routed distance.

---

## 6. Testing Strategy

Every silver model has a matching `.yml` file with column tests. Tests run with `dbt build`, so a failing test stops downstream models.

### Silver test coverage

Coverage standard for every silver `.yml`:

| Model | Column | Tests |
|---|---|---|
| `users` | `user_id` | `unique`, `not_null` |
| | `signup_at`, `updated_at` | `not_null` |
| | `account_status` | `not_null`, `accepted_values` |
| `restaurants` | `restaurant_id` | `unique`, `not_null` |
| | `restaurant_name`, `is_active` | `not_null` |
| | `city` | `not_null`, `accepted_values` (Lisbon, Porto, Braga, Coimbra) |
| | `latitude`, `longitude` | range check (−90 to 90, −180 to 180) |
| | `avg_prep_time_mins` | value `> 0` |
| `couriers` | `courier_id` | `unique`, `not_null` |
| | `city` | `accepted_values` (four cities) |
| | `vehicle_type` | `not_null`, `accepted_values` |
| `orders` | `order_id` | `unique`, `not_null` |
| | `user_id` | `not_null`, `relationships` → `users` |
| | `restaurant_id` | `not_null`, `relationships` → `restaurants` |
| | `courier_id` | `relationships` → `couriers` |
| | `order_status` | `not_null`, `accepted_values` |
| | `placed_at` | `not_null` |
| | `subtotal_amount`, `delivery_fee`, `discount_amount`, `total_amount` | value `>= 0` |
| `order_items` | `order_item_id` | `unique`, `not_null` |
| | `order_id` | `not_null`, `relationships` → `orders` |
| | `quantity` | `not_null`, value `> 0` |
| | `unit_price`, `line_total` | value `>= 0` |
| `payments` | `payment_id` | `unique`, `not_null` |
| | `order_id` | `not_null`, `relationships` → `orders` |
| | `payment_status`, `payment_method` | `not_null`, `accepted_values` |
| | `currency` | `accepted_values` (`EUR`) |
| | `amount` | value `>= 0` |
| | `attempt_number` | value `>= 1` |
| | `order_id` + `attempt_number` | unique combination |
| `app_events` | `event_id` | `unique`, `not_null` |
| | `session_id`, `event_name`, `event_timestamp` | `not_null` |
| | `device_platform` | `accepted_values` |
| | `user_id` | `relationships` → `users` |
| | `restaurant_id` | `relationships` → `restaurants` |
| `driver_gps_pings` | `ping_id` | `unique`, `not_null` |
| | `courier_id` | `not_null`, `relationships` → `couriers` |
| | `ping_timestamp`, `courier_status` | `not_null` |
| | `latitude`, `longitude` | range check |
| | `speed_kmh` | value `>= 0` |
| | `heading_deg` | between 0 and 360 |
| | `battery_pct` | between 0 and 100 |
| `courier_shifts_incentives` | `shift_id` | `unique`, `not_null` |
| | `courier_id` | `not_null`, `relationships` → `couriers` |
| | `shift_start_ts`, `shift_end_ts` | `not_null`, end after start |
| | `base_hourly_rate`, `peak_bonus_per_order` | value `>= 0` |
| `marketing_campaigns_promos` | `campaign_promo_id` | `unique`, `not_null` |
| | `promo_code` | `not_null` |
| | `discount_type` | `not_null`, `accepted_values` |
| | `discount_value`, `min_order_subtotal` | value `>= 0` |
| | `start_date`, `end_date` | `not_null`, end on or after start |
| `restaurant_commission_contracts` | `contract_id` | `unique`, `not_null` |
| | `restaurant_id` | `not_null`, `relationships` → `restaurants` |
| | `commission_pct` | `not_null`, between 0 and 100 |
| | `effective_from` | `not_null` |
| | `effective_to` | on or after `effective_from` |
| `support_refunds_disputes` | `ticket_id` | `unique`, `not_null` |
| | `order_id` | `relationships` → `orders` |
| | `status` | `not_null`, `accepted_values` |
| | `refund_amount` | value `>= 0` |

Notes on this matrix:

- `accepted_values` lists must come from profiling the real data. Known values used in the models: payments `succeeded` and `failed`, refund tickets `approved` and `pending`.
- Range and comparison checks use `dbt_utils.expression_is_true` (declare `dbt-labs/dbt_utils` in `packages.yml`, then run `dbt deps`).
- Postgres tables are loaded in full on every run, so bronze can hold several versions of the same row. If `unique` fails on a mutable table (`orders`, `users`, `payments`), it set that test to `severity: warn`.
- `relationships` tests ignore `NULL`, so nullable keys such as `orders.courier_id` pass for unassigned orders.

### Gold and source tests

- **Gold:** `unique` and `not_null` on each grain key (`order_id`, `shift_id`, `session_id`, `order_item_id` and the dimension keys), plus `relationships` from facts to dimensions.
- **Sources:** freshness checks on the Postgres bronze tables (warn after 2 days).

---

## 7. Project Structure

```text
dbt/cdebite_dbt/
├── dbt_project.yml
├── packages.yml
├── package-lock.yml
├── macros/
│   └── generate_schema_name.sql
├── models/
│   ├── silver/
│   │   ├── postgres/           # sources.yml + 6 models (.sql and .yml)
│   │   ├── event_streams/      # sources.yml + app_events, driver_gps_pings
│   │   └── spreadsheets/       # sources.yml + 4 models
│   ├── intermediate/
│   │   ├── int_order_profitability.sql
│   │   ├── int_delivery_performance.sql
│   │   ├── int_courier_shift_performance.sql
│   │   └── int_marketing_funnel.sql
│   └── gold/
│       ├── dim_users.sql
│       ├── dim_restaurants.sql
│       ├── dim_couriers.sql
│       ├── dim_date.sql
│       ├── fct_order_items.sql
│       ├── fct_order_profitability.sql
│       ├── fct_delivery_performance.sql
│       ├── fct_courier_shift_performance.sql
│       └── fct_marketing_funnel.sql
├── analyses/
├── seeds/
├── snapshots/
└── tests/
```

---

## 8. Setup and Run

### Prerequisites

- Python 3.12 and `dbt-databricks==1.13.1`
- A Databricks SQL warehouse
- Bronze tables already loaded in `cdebite.bronze` (see the main README)

### Connection profile

Create `~/.dbt/profiles.yml` (outside the repository). 

```yaml
cdebite_dbt:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: cdebite
      schema: <default>
      host: <workspace-host>
      http_path: <sql-warehouse-http-path>
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      threads: 8
```

The profile name must match the `profile` value in `dbt_project.yml`.

### Commands

```bash
cd dbt/cdebite_dbt

dbt deps                           # install packages
dbt debug                          # verify the connection
dbt source freshness               # check bronze freshness

dbt build                          # run all models and tests, in dependency order
dbt build --select silver          # silver layer only
dbt build --select +fct_order_profitability   # one mart and everything it depends on
dbt test --select silver           # silver tests only

dbt docs generate && dbt docs serve   # browse documentation and lineage
```

In production, Airflow runs `dbt build` automatically after the three ingestion jobs finish.

---

## 9. Conventions and Linting

- One `.sql` and one `.yml` per model, with the same name.
- Silver names match the source entity (`orders`). Intermediate uses `int_`. Gold uses `dim_` and `fct_`.
- Every gold model states its **grain** in a comment at the top.
- SQL is linted with SQLFluff in CI on every pull request:

```bash
sqlfluff lint models/
```

---

## 10. Assumptions and Known Issues

Business assumptions to confirm with Finance and Operations:

- `commission_pct` is stored as 0–100 (15 means 15%) and commission applies to `subtotal_amount`.
- Customer discounts and **approved** refunds are borne by the platform. Pending refunds are reported but not deducted.
- Successful payments are those with status `succeeded`.
