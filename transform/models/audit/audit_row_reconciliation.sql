{#-
    Row-count reconciliation, one row per landed source file:

        raw_rows  = staged_rows                                   (staging never drops rows)
        staged_rows - excluded_rows = valid_rows                  (excluded counted by rule)
        valid_rows - duplicate_rows = expected_fact_rows          (exact duplicates collapsed)
        expected_fact_rows = fact_rows                            (nothing lost in the merge)

    tests/assert_row_counts_reconcile.sql fails the build if any equality breaks.
-#}
with raw as (

    select parse_filename(filename) as source_file_name, count(*) as raw_rows
    from {{ source('tlc', 'yellow_tripdata') }}
    group by 1

),

staged as (

    select
        source_file_name,
        source_file_month,
        count(*) as staged_rows,
        count(*) filter (where exclusion_reason = 'missing_timestamp') as excluded_missing_timestamp,
        count(*) filter (where exclusion_reason = 'pickup_outside_file_window') as excluded_pickup_outside_window,
        count(*) filter (where exclusion_reason = 'non_positive_duration') as excluded_non_positive_duration,
        count(*) filter (where exclusion_reason = 'duration_over_24h') as excluded_duration_over_24h,
        count(*) filter (where exclusion_reason = 'negative_amount') as excluded_negative_amount,
        count(*) filter (where exclusion_reason is not null) as excluded_rows,
        count(*) filter (where exclusion_reason is null) as valid_rows,
        count(*) filter (where exclusion_reason is null and is_late_arriving) as late_arriving_valid_rows
    from {{ ref('stg_tlc__yellow_trips') }}
    group by 1, 2

),

-- Same rule as fact_trips: of several copies of a trip_key, the latest ingested one wins.
surviving as (

    select source_file_name, count(*) as expected_fact_rows
    from (
        select source_file_name
        from {{ ref('stg_tlc__yellow_trips') }}
        where exclusion_reason is null
        qualify row_number() over (
            partition by trip_key order by ingested_at desc, source_file_month desc, source_file_name desc
        ) = 1
    )
    group by 1

),

fact as (

    select source_file_month, count(*) as fact_rows, count(*) filter (where is_late_arriving) as fact_late_rows
    from {{ ref('fact_trips') }}
    group by 1

)

select
    staged.source_file_month,
    staged.source_file_name,
    coalesce(raw.raw_rows, 0) as raw_rows,
    staged.staged_rows,
    staged.excluded_missing_timestamp,
    staged.excluded_pickup_outside_window,
    staged.excluded_non_positive_duration,
    staged.excluded_duration_over_24h,
    staged.excluded_negative_amount,
    staged.excluded_rows,
    staged.valid_rows,
    staged.valid_rows - coalesce(surviving.expected_fact_rows, 0) as duplicate_rows,
    coalesce(surviving.expected_fact_rows, 0) as expected_fact_rows,
    coalesce(fact.fact_rows, 0) as fact_rows,
    staged.late_arriving_valid_rows,
    coalesce(fact.fact_late_rows, 0) as fact_late_arriving_rows
from staged
left join raw using (source_file_name)
left join surviving using (source_file_name)
left join fact using (source_file_month)
