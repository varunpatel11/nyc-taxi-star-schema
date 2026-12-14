{#-
    Grain: one row per distinct yellow taxi trip (trip_key).

    Incremental strategy
    - Watermark on LOAD time (ingested_at from the landing manifest), never on pickup time.
      A trip that arrives late, in a later month's file, has an old pickup_at but a new
      ingested_at, so it is picked up. A pickup-time watermark would silently drop it.
    - MERGE on trip_key, a hash of every attribute of the record. Re-processing the same file
      updates rows in place instead of duplicating them, so any run can be repeated safely.
    - var('reprocess_months') forces given source months back through the merge (backfills).
      Airflow always passes the run's own month, which makes each DAG run idempotent.

    Zones are joined to the version valid at pickup time (SCD Type 2 range join).
-#}
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='trip_key',
        on_schema_change='fail'
    )
}}

{%- set reprocess_months = var('reprocess_months') -%}
{%- if reprocess_months is string -%}{%- set reprocess_months = [reprocess_months] -%}{%- endif %}

with batch as (

    select *
    from {{ ref('stg_tlc__yellow_trips') }}
    where exclusion_reason is null
    {%- if is_incremental() %}
      and (
            ingested_at > (select coalesce(max(_ingested_at), timestamp '1900-01-01') from {{ this }})
            {%- for month in reprocess_months %}
            or source_file_month = cast('{{ month }}-01' as date)
            {%- endfor %}
          )
    {%- endif %}
    -- Exact duplicates share a trip_key. Keep the most recently ingested copy, which is also
    -- what the merge does when the duplicate arrives in a later batch.
    qualify row_number() over (
        partition by trip_key order by ingested_at desc, source_file_month desc, source_file_name desc
    ) = 1

),

dim_zone as (select * from {{ ref('dim_zone') }}),
dim_vendor as (select * from {{ ref('dim_vendor') }}),
dim_rate_code as (select * from {{ ref('dim_rate_code') }}),
dim_payment_type as (select * from {{ ref('dim_payment_type') }})

select
    batch.trip_key,
    cast(strftime(batch.pickup_at, '%Y%m%d') as integer) as pickup_date_key,
    cast(strftime(batch.dropoff_at, '%Y%m%d') as integer) as dropoff_date_key,
    coalesce(pickup_zone.zone_sk, {{ unknown_key() }}) as pickup_zone_sk,
    coalesce(dropoff_zone.zone_sk, {{ unknown_key() }}) as dropoff_zone_sk,
    coalesce(dim_vendor.vendor_sk, {{ unknown_key() }}) as vendor_sk,
    coalesce(dim_rate_code.rate_code_sk, {{ unknown_key() }}) as rate_code_sk,
    coalesce(dim_payment_type.payment_type_sk, {{ unknown_key() }}) as payment_type_sk,

    batch.pickup_at,
    batch.dropoff_at,
    hour(batch.pickup_at) as pickup_hour,
    batch.is_store_and_forward,

    batch.passenger_count,
    batch.trip_distance_miles,
    datediff('second', batch.pickup_at, batch.dropoff_at) as trip_duration_seconds,
    batch.fare_amount,
    batch.extra_amount,
    batch.mta_tax_amount,
    batch.tip_amount,
    batch.tolls_amount,
    batch.improvement_surcharge_amount,
    batch.congestion_surcharge_amount,
    batch.airport_fee_amount,
    batch.total_amount,

    batch.is_late_arriving,
    batch.source_file_month,
    batch.ingested_at as _ingested_at,
    cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as _loaded_at
from batch
left join dim_zone as pickup_zone
    on pickup_zone.location_id = batch.pickup_location_id
   and batch.pickup_at >= pickup_zone.valid_from
   and batch.pickup_at < pickup_zone.valid_to
-- Drop-off zone is also resolved at pickup time: one point in time per trip keeps the two
-- zone keys consistent with each other.
left join dim_zone as dropoff_zone
    on dropoff_zone.location_id = batch.dropoff_location_id
   and batch.pickup_at >= dropoff_zone.valid_from
   and batch.pickup_at < dropoff_zone.valid_to
left join dim_vendor on dim_vendor.vendor_id = batch.vendor_id
left join dim_rate_code on dim_rate_code.rate_code_id = batch.rate_code_id
left join dim_payment_type on dim_payment_type.payment_type_id = batch.payment_type_id
