-- Busiest three pickup zones for each hour of a weekday.
select
    pickup_hour,
    rank_in_hour,
    borough,
    zone_name,
    trip_count,
    avg_trips_per_active_day,
    avg_total_amount
from {{ ref('mart_zone_hourly_demand') }}
where day_type = 'weekday'
  and rank_in_hour <= 3
order by pickup_hour, rank_in_hour
