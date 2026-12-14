{#- Grain: pickup zone x hour of day x weekday/weekend. Rebuilt in full each run (it is small
    and every new trip changes the ranks). Answers "which zones are busiest at 6 pm?". -#}
with trips as (

    select
        dim_zone.location_id,
        dim_zone.borough,
        dim_zone.zone_name,
        fact.pickup_hour,
        dim_date.is_weekend,
        fact.pickup_date_key,
        fact.total_amount,
        fact.trip_duration_seconds
    from {{ ref('fact_trips') }} as fact
    inner join {{ ref('dim_zone') }} as dim_zone on dim_zone.zone_sk = fact.pickup_zone_sk
    inner join {{ ref('dim_date') }} as dim_date on dim_date.date_key = fact.pickup_date_key

)

select
    location_id,
    borough,
    zone_name,
    pickup_hour,
    case when is_weekend then 'weekend' else 'weekday' end as day_type,
    count(*) as trip_count,
    count(distinct pickup_date_key) as active_days,
    round(count(*) / count(distinct pickup_date_key), 1) as avg_trips_per_active_day,
    round(avg(total_amount), 2) as avg_total_amount,
    round(avg(trip_duration_seconds) / 60, 1) as avg_duration_minutes,
    rank() over (partition by pickup_hour, is_weekend order by count(*) desc) as rank_in_hour
from trips
group by location_id, borough, zone_name, pickup_hour, is_weekend
