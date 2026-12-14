{#-
    One row per raw trip record, typed and renamed. Nothing is filtered here: rows that fail a
    cleansing rule get an exclusion_reason instead, so raw and staging row counts always match
    and every dropped row can be counted by reason (see audit_row_reconciliation).
-#}
{%- set money_columns = [
    ('fare_amount', 'fare_amount'),
    ('extra', 'extra_amount'),
    ('mta_tax', 'mta_tax_amount'),
    ('tip_amount', 'tip_amount'),
    ('tolls_amount', 'tolls_amount'),
    ('improvement_surcharge', 'improvement_surcharge_amount'),
    ('congestion_surcharge', 'congestion_surcharge_amount'),
    ('Airport_fee', 'airport_fee_amount'),
    ('total_amount', 'total_amount'),
] -%}

with source as (

    select * from {{ source('tlc', 'yellow_tripdata') }}

),

manifest as (

    select
        name as source_file_name,
        cast(ingested_at_utc as timestamp) as ingested_at
    from {{ source('tlc', 'landing_manifest') }}
    where dataset = 'yellow_tripdata'

),

renamed as (

    select
        cast(VendorID as integer) as vendor_id,
        cast(tpep_pickup_datetime as timestamp) as pickup_at,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_at,
        cast(PULocationID as integer) as pickup_location_id,
        cast(DOLocationID as integer) as dropoff_location_id,
        cast(passenger_count as integer) as passenger_count,
        cast(trip_distance as decimal(10, 2)) as trip_distance_miles,
        cast(RatecodeID as integer) as rate_code_id,
        case store_and_fwd_flag when 'Y' then true when 'N' then false end as is_store_and_forward,
        cast(payment_type as integer) as payment_type_id,
        {%- for raw, renamed in money_columns %}
        cast({{ raw }} as decimal(12, 2)) as {{ renamed }},
        {%- endfor %}
        parse_filename(filename) as source_file_name,
        cast(
            strptime(regexp_extract(filename, 'yellow_tripdata_(\d{4}-\d{2})\.parquet$', 1) || '-01', '%Y-%m-%d')
            as date
        ) as source_file_month
    from source

),

keyed as (

    select
        -- TLC publishes no trip id. The key hashes every attribute of the record, so the same
        -- trip delivered twice (or in two files) gets the same key and is merged, not duplicated.
        {{ hash_key([
            'vendor_id', 'pickup_at', 'dropoff_at', 'pickup_location_id', 'dropoff_location_id',
            'passenger_count', 'trip_distance_miles', 'rate_code_id', 'is_store_and_forward',
            'payment_type_id', 'fare_amount', 'extra_amount', 'mta_tax_amount', 'tip_amount',
            'tolls_amount', 'improvement_surcharge_amount', 'congestion_surcharge_amount',
            'airport_fee_amount', 'total_amount'
        ]) }} as trip_key,
        renamed.*,
        manifest.ingested_at,
        renamed.pickup_at < renamed.source_file_month as is_late_arriving
    from renamed
    left join manifest using (source_file_name)

)

select
    *,
    -- Cleansing rules, first match wins. Documented in docs/MODELING.md#cleansing-rules.
    case
        when pickup_at is null or dropoff_at is null
            then 'missing_timestamp'
        -- Accept pickups from late_arrival_max_months before the file month (late arrivals)
        -- up to one day after it (trips starting just after midnight on the 1st that TLC
        -- filed in the earlier month). Anything else is a broken clock: 2002, 2008, ...
        when pickup_at < source_file_month - to_months({{ var('late_arrival_max_months') }})
          or pickup_at >= source_file_month + to_months(1) + interval 1 day
            then 'pickup_outside_file_window'
        when dropoff_at <= pickup_at
            then 'non_positive_duration'
        when dropoff_at - pickup_at > interval 24 hours
            then 'duration_over_24h'
        when least(
            {%- for _, col in money_columns %}
            coalesce({{ col }}, 0){{ "," if not loop.last }}
            {%- endfor %}
        ) < 0
            then 'negative_amount'
    end as exclusion_reason
from keyed
