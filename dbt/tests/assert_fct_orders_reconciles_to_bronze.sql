-- Reconciliation: every order id ever delivered to bronze appears in fct_orders, and fct_orders
-- has no order ids that bronze never received. Returns the mismatched keys; zero rows passes.

with bronze_keys as (

    select distinct cast(ID as int) as order_id
    from {{ source('jaffle', 'orders') }}

),

mart_keys as (

    select order_id from {{ ref('fct_orders') }}

)

select
    coalesce(bronze_keys.order_id, mart_keys.order_id) as order_id,
    case
        when mart_keys.order_id is null then 'missing from fct_orders'
        else 'not in bronze'
    end as problem
from bronze_keys
full outer join mart_keys
    on bronze_keys.order_id = mart_keys.order_id
where bronze_keys.order_id is null
   or mart_keys.order_id is null
