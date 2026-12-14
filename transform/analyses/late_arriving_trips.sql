-- Late-arriving trips: which file they came in, which month they belong to, and the money
-- that would be missing from those days if the load filtered on pickup date.
select
    strftime(source_file_month, '%Y-%m') as arrived_in_file,
    strftime(pickup_at, '%Y-%m') as pickup_month,
    count(*) as trips,
    min(pickup_at) as earliest_pickup,
    max(pickup_at) as latest_pickup,
    sum(total_amount) as total_amount
from {{ ref('fact_trips') }}
where is_late_arriving
group by all
order by 1, 2
