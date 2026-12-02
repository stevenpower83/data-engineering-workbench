-- Reconciliation: fct_sales_orders holds exactly the orders of each system's staging model.
-- Returns one row per system whose counts differ; zero rows passes.

with expected as (

    select 'jaffle' as source_system, count(*) as orders from {{ ref('stg_jaffle__orders') }}
    union all
    select 'northwind', count(*) from {{ ref('stg_northwind__orders') }}

),

actual as (

    select source_system, count(*) as orders
    from {{ ref('fct_sales_orders') }}
    group by source_system

)

select
    expected.source_system,
    expected.orders as staged,
    coalesce(actual.orders, 0) as in_mart
from expected
left join actual
    on expected.source_system = actual.source_system
where expected.orders <> coalesce(actual.orders, 0)
