with days as (
    select dateadd(day, seq4(), '2015-01-01'::date) as date_day
    from table(generator(rowcount => 5000))
)

select
    date_day,
    year(date_day)                          as year,
    month(date_day)                         as month,
    day(date_day)                           as day_of_month,
    dayofweekiso(date_day)                  as day_of_week_iso,
    dayname(date_day)                       as day_name,
    date_trunc('week', date_day)::date      as week_start,
    dayofweekiso(date_day) in (6, 7)        as is_weekend
from days
