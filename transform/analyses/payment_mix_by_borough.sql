-- A full star join: share of trips and average tip rate by payment type and pickup borough.
-- Tip rate is only meaningful for card trips; TLC does not record cash tips.
select
    zone.borough as pickup_borough,
    payment.payment_type_description as payment_type,
    count(*) as trips,
    round(100.0 * count(*) / sum(count(*)) over (partition by zone.borough), 1) as pct_of_borough_trips,
    round(100.0 * sum(fact.tip_amount) / nullif(sum(fact.fare_amount), 0), 1) as tip_pct_of_fare
from {{ ref('fact_trips') }} as fact
inner join {{ ref('dim_zone') }} as zone on zone.zone_sk = fact.pickup_zone_sk
inner join {{ ref('dim_payment_type') }} as payment on payment.payment_type_sk = fact.payment_type_sk
group by zone.borough, payment.payment_type_description
order by pickup_borough, trips desc
