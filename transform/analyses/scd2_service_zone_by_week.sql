-- Point-in-time attribution with SCD Type 2. Pickups in the four zones of the SIMULATED
-- 2024-02-15 reassignment are reported under the service_zone that was valid at pickup time,
-- so the week of 2024-02-12 splits across both versions. Joining on location_id to the
-- current row instead would restate all history as "Yellow Zone".
select
    date_trunc('week', fact.pickup_at) as pickup_week,
    zone.service_zone as service_zone_at_pickup,
    count(*) as trips,
    count(distinct zone.location_id) as zones
from {{ ref('fact_trips') }} as fact
inner join {{ ref('dim_zone') }} as zone on zone.zone_sk = fact.pickup_zone_sk
where zone.location_id in (select location_id from {{ ref('zone_changes') }})
group by all
order by 1, 2
