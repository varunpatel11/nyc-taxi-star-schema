{#-
    Grain: pickup date x pickup borough.

    Incremental by DATE, recomputing only the dates touched by this run's fact rows. A late
    trip in March's file with a February pickup touches a February date, so that whole date is
    deleted and rebuilt from the fact (delete+insert on pickup_date_key). Appending would
    double count; a pickup-date watermark would miss the late trip.
-#}
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='pickup_date_key',
        on_schema_change='fail'
    )
}}

with fact as (

    select * from {{ ref('fact_trips') }}

)

{%- if is_incremental() %},

touched_dates as (

    select distinct pickup_date_key
    from fact
    where _loaded_at > (select max(_fact_loaded_at) from {{ this }})

)
{%- endif %}

select
    dim_date.date_day as pickup_date,
    fact.pickup_date_key,
    dim_zone.borough as pickup_borough,
    count(*) as trip_count,
    sum(fact.total_amount) as total_amount,
    sum(fact.fare_amount) as fare_amount,
    sum(fact.tip_amount) as tip_amount,
    round(avg(fact.trip_distance_miles), 2) as avg_trip_distance_miles,
    round(sum(fact.total_amount) / count(*), 2) as avg_total_amount,
    count(*) filter (where fact.is_late_arriving) as late_arriving_trip_count,
    (select max(_loaded_at) from fact) as _fact_loaded_at
from fact
inner join {{ ref('dim_date') }} as dim_date on dim_date.date_key = fact.pickup_date_key
inner join {{ ref('dim_zone') }} as dim_zone on dim_zone.zone_sk = fact.pickup_zone_sk
{%- if is_incremental() %}
where fact.pickup_date_key in (select pickup_date_key from touched_dates)
{%- endif %}
group by all
