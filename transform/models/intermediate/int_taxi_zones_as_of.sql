{#-
    The zone lookup "as the upstream system showed it" just before var('zone_as_of')
    (exclusive, like an Airflow data interval end).

    TLC publishes zones as a single current file with no change history. To demonstrate SCD
    Type 2 we overlay a SIMULATED change log (seeds/zone_changes.csv). Airflow passes the run's
    data interval end as zone_as_of, so the January run sees the original zones and the February
    run sees the reassignment; the snapshot snap_taxi_zones records both versions.

    updated_at drives the snapshot's timestamp strategy: the effective date of the latest change
    applied, or 1900-01-01 for a zone that has never changed (the file gives no earlier date).
-#}
with zones as (

    select * from {{ ref('stg_tlc__taxi_zones') }}

),

latest_change as (

    select *
    from {{ ref('zone_changes') }}
    where effective_at < cast('{{ var("zone_as_of") }}' as timestamp)
    qualify row_number() over (partition by location_id order by effective_at desc) = 1

)

select
    zones.location_id,
    zones.borough,
    zones.zone_name,
    coalesce(latest_change.new_service_zone, zones.service_zone) as service_zone,
    coalesce(latest_change.effective_at, timestamp '1900-01-01') as updated_at
from zones
left join latest_change using (location_id)
