-- The incremental mart must equal a full recomputation from the fact. This is what catches a
-- late-arriving trip that updated the fact but not the day it belongs to in the mart.
with expected as (

    select
        fact.pickup_date_key,
        zone.borough as pickup_borough,
        count(*) as trip_count,
        sum(fact.total_amount) as total_amount
    from {{ ref('fact_trips') }} as fact
    inner join {{ ref('dim_zone') }} as zone on zone.zone_sk = fact.pickup_zone_sk
    group by all

),

actual as (

    select pickup_date_key, pickup_borough, trip_count, total_amount
    from {{ ref('mart_daily_revenue_by_borough') }}

)

select
    coalesce(expected.pickup_date_key, actual.pickup_date_key) as pickup_date_key,
    coalesce(expected.pickup_borough, actual.pickup_borough) as pickup_borough,
    expected.trip_count as expected_trips,
    actual.trip_count as actual_trips,
    expected.total_amount as expected_total,
    actual.total_amount as actual_total
from expected
full outer join actual
    on expected.pickup_date_key = actual.pickup_date_key
   and expected.pickup_borough = actual.pickup_borough
where expected.trip_count is distinct from actual.trip_count
   or expected.total_amount is distinct from actual.total_amount
