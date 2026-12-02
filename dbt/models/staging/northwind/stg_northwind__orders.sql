with source as (

    select * from {{ source('northwind', 'orders') }}

),

renamed as (

    -- OData sends ISO 8601 strings (1996-07-04T00:00:00Z) and decimals as text in bronze.
    select
        cast(OrderID as int)                          as order_id,
        CustomerID                                    as customer_id,
        cast(left(OrderDate, 10) as date)             as order_date,
        cast(left(ShippedDate, 10) as date)           as shipped_date,
        cast(Freight as decimal(10, 2))               as freight,
        ShipCountry                                   as ship_country,
        _batch_id                                     as batch_id,
        _ingested_at                                  as ingested_at
    from source

),

latest_delivery as (

    select
        *,
        max(ingested_at) over (partition by order_id) as latest_ingested_at
    from renamed

)

select
    order_id,
    customer_id,
    order_date,
    shipped_date,
    freight,
    ship_country,
    batch_id,
    ingested_at
from latest_delivery
where ingested_at = latest_ingested_at
