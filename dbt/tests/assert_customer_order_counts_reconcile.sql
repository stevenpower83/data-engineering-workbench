-- Reconciliation: dim_customers' order counts add up to the rows in fct_orders.
-- Returns one row if they differ; zero rows passes.

with counted as (

    select
        (select sum(number_of_orders) from {{ ref('dim_customers') }}) as orders_in_dim,
        (select count(*) from {{ ref('fct_orders') }})                 as orders_in_fact

)

select *
from counted
where orders_in_dim <> orders_in_fact
