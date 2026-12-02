-- One row per customer, with order history. Customers without orders are kept.

with customers as (

    select * from {{ ref('stg_jaffle__customers') }}

),

orders as (

    select * from {{ ref('fct_orders') }}

),

order_history as (

    select
        customer_id,
        min(order_date) as first_order_date,
        max(order_date) as most_recent_order_date,
        count(*)        as number_of_orders
    from orders
    group by customer_id

)

select
    customers.customer_id,
    customers.first_name,
    customers.last_name,
    order_history.first_order_date,
    order_history.most_recent_order_date,
    coalesce(order_history.number_of_orders, 0) as number_of_orders
from customers
left join order_history
    on customers.customer_id = order_history.customer_id
