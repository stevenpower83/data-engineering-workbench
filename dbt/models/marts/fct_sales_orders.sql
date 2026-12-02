-- Orders from every source system in one shape. Each system keeps its own ids, so the key
-- combines system and id. This is the cross-source table; fct_orders stays Jaffle-only.

with jaffle as (

    select
        'jaffle'                                     as source_system,
        cast(order_id as varchar(20))                as order_id,
        cast(customer_id as varchar(20))             as customer_id,
        order_date,
        order_status                                 as status,
        batch_id                                     as source_batch_id
    from {{ ref('stg_jaffle__orders') }}

),

northwind as (

    select
        'northwind'                                  as source_system,
        cast(order_id as varchar(20))                as order_id,
        customer_id,
        order_date,
        case when shipped_date is null then 'placed' else 'shipped' end as status,
        batch_id                                     as source_batch_id
    from {{ ref('stg_northwind__orders') }}

),

unioned as (

    select * from jaffle
    union all
    select * from northwind

)

select
    source_system + ':' + order_id as order_key,
    source_system,
    order_id,
    customer_id,
    order_date,
    status,
    source_batch_id
from unioned
