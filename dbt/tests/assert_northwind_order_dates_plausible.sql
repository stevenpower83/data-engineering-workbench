-- Data quality: every Northwind order date falls in a plausible range, not before 1990 and not in
-- the future. A date outside it means a bad cast or a corrupt delivery, not a real order. A null
-- shipped date is an order that hasn't shipped yet, so it passes. Returns the offending orders;
-- zero rows passes.

with orders as (

    select order_id, order_date, shipped_date
    from {{ ref('stg_northwind__orders') }}

),

bounds as (

    select
        cast('1990-01-01' as date)         as earliest,
        cast(current_timestamp as date)    as latest

)

select
    orders.order_id,
    orders.order_date,
    orders.shipped_date
from orders
cross join bounds
where orders.order_date not between bounds.earliest and bounds.latest
   or orders.shipped_date not between bounds.earliest and bounds.latest
