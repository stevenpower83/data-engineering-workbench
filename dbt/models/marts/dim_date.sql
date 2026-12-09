-- One row per calendar day, from the first to the last order date in fct_sales_orders, so every
-- order date joins to a day. Fabric Warehouse has no recursive CTEs, so the days come from a
-- numbers list built by cross-joining digits: 0 to 99,999, about 270 years of days.

with bounds as (

    select
        min(order_date) as first_date,
        max(order_date) as last_date
    from {{ ref('fct_sales_orders') }}

),

digits as (

    select n from (values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) as digits (n)

),

numbers as (

    select
        ones.n
        + 10 * tens.n
        + 100 * hundreds.n
        + 1000 * thousands.n
        + 10000 * ten_thousands.n as n
    from digits as ones
    cross join digits as tens
    cross join digits as hundreds
    cross join digits as thousands
    cross join digits as ten_thousands

),

days as (

    select cast(dateadd(day, numbers.n, bounds.first_date) as date) as date_key
    from bounds
    inner join numbers
        on numbers.n <= datediff(day, bounds.first_date, bounds.last_date)

)

select
    date_key,
    datepart(year, date_key)                    as calendar_year,
    datepart(quarter, date_key)                 as calendar_quarter,
    datepart(month, date_key)                   as calendar_month,
    datepart(iso_week, date_key)                as iso_week,
    -- ISO day of week, 1 = Monday to 7 = Sunday. Counted from Monday 1900-01-01 instead of
    -- datepart(weekday), which depends on the session's DATEFIRST setting.
    datediff(day, '19000101', date_key) % 7 + 1 as day_of_week
from days
