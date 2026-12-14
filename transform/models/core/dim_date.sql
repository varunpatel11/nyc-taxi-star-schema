{#- Calendar dimension. date_key is a yyyymmdd integer: readable, sortable, and it lets a fact be
    filtered by date without a join. The range covers every pickup the cleansing rules accept. -#}
with days as (

    select cast(range as date) as date_day
    from range(date '2009-01-01', date '2031-01-01', interval 1 day)

)

select
    cast(strftime(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    year(date_day) as year,
    quarter(date_day) as quarter,
    month(date_day) as month,
    monthname(date_day) as month_name,
    cast(date_trunc('month', date_day) as date) as month_start,
    day(date_day) as day_of_month,
    isodow(date_day) as iso_day_of_week,
    dayname(date_day) as day_name,
    isodow(date_day) in (6, 7) as is_weekend
from days
