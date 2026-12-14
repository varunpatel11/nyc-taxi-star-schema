-- Point-in-time correctness of the SCD Type 2 join: each trip must reference the zone version
-- whose [valid_from, valid_to) window contains its pickup time, for both pickup and drop-off.
select fact.trip_key, fact.pickup_at, zone.location_id, zone.valid_from, zone.valid_to, 'pickup' as side
from {{ ref('fact_trips') }} as fact
inner join {{ ref('dim_zone') }} as zone on zone.zone_sk = fact.pickup_zone_sk
where not (fact.pickup_at >= zone.valid_from and fact.pickup_at < zone.valid_to)

union all

select fact.trip_key, fact.pickup_at, zone.location_id, zone.valid_from, zone.valid_to, 'dropoff' as side
from {{ ref('fact_trips') }} as fact
inner join {{ ref('dim_zone') }} as zone on zone.zone_sk = fact.dropoff_zone_sk
where not (fact.pickup_at >= zone.valid_from and fact.pickup_at < zone.valid_to)
