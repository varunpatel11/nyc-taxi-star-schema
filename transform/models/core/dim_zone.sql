{#-
    SCD Type 2 zone dimension built from the snapshot. One row per zone version.

    zone_sk hashes (location_id, dbt_valid_from), so it is stable across rebuilds and every
    historical fact row keeps pointing at the version that was valid at its pickup time.

    The first observed version of each zone is extended back to 1900-01-01: the snapshot cannot
    know states it never saw, and without this a trip older than the first snapshot would find
    no version at all.
-#}
with versions as (

    select
        location_id,
        borough,
        zone_name,
        service_zone,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (partition by location_id order by dbt_valid_from) as version_number
    from {{ ref('snap_taxi_zones') }}

)

select
    {{ hash_key(['location_id', 'dbt_valid_from']) }} as zone_sk,
    location_id,
    borough,
    zone_name,
    service_zone,
    case when version_number = 1 then timestamp '1900-01-01' else dbt_valid_from end as valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to = timestamp '9999-12-31' as is_current,
    version_number
from versions

union all

select
    {{ unknown_key() }} as zone_sk,
    -1 as location_id,
    'Unknown' as borough,
    'Unknown' as zone_name,
    'Unknown' as service_zone,
    timestamp '1900-01-01' as valid_from,
    timestamp '9999-12-31' as valid_to,
    true as is_current,
    1 as version_number
