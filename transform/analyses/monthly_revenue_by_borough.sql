-- Monthly roll-up of the daily mart.
select
    date_trunc('month', pickup_date) as month,
    pickup_borough,
    sum(trip_count) as trips,
    sum(total_amount) as total_amount,
    round(sum(tip_amount) / nullif(sum(fare_amount), 0) * 100, 1) as tip_pct_of_fare
from {{ ref('mart_daily_revenue_by_borough') }}
group by all
order by month, total_amount desc
