-- One row per order, with its customer. The gold-layer table consumers read.

with orders as (

    select * from {{ ref('stg_jaffle__orders') }}

),

customers as (

    select * from {{ ref('stg_jaffle__customers') }}

)

select
    orders.order_id,
    orders.order_date,
    orders.order_status,
    orders.customer_id,
    customers.first_name + ' ' + customers.last_name as customer_name,
    orders.batch_id                                  as source_batch_id
from orders
left join customers
    on orders.customer_id = customers.customer_id
