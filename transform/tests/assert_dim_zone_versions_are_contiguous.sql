-- SCD Type 2 shape: per location, versions must not overlap or leave gaps, and exactly one
-- version is current (open-ended).
with ordered as (

    select
        location_id,
        valid_from,
        valid_to,
        is_current,
        lead(valid_from) over (partition by location_id order by valid_from) as next_valid_from
    from {{ ref('dim_zone') }}

)

select location_id, 'gap_or_overlap' as problem
from ordered
where next_valid_from is not null and next_valid_from <> valid_to

union all

select location_id, 'current_versions_' || count(*) as problem
from ordered
group by location_id
having count(*) filter (where is_current) <> 1
