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

-- The model has an enforced contract (_marts__models.yml): cast every column to its declared type,
-- so the table's shape comes from here and not from whatever the sources happen to send.
select
    cast(source_system + ':' + order_id as varchar(30)) as order_key,
    cast(source_system as varchar(9))                   as source_system,
    cast(order_id as varchar(20))                       as order_id,
    cast(customer_id as varchar(20))                    as customer_id,
    cast(order_date as date)                            as order_date,
    cast(status as varchar(20))                         as status,
    cast(source_batch_id as varchar(16))                as source_batch_id
from unioned
