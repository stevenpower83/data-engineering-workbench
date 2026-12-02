with source as (

    select * from {{ source('northwind', 'customers') }}

),

renamed as (

    select
        CustomerID   as customer_id,
        CompanyName  as company_name,
        ContactName  as contact_name,
        City         as city,
        Country      as country,
        _batch_id    as batch_id,
        _ingested_at as ingested_at
    from source

),

latest_delivery as (

    -- Bronze keeps every landed batch. Staging shows each customer as of its latest delivery.
    select
        *,
        max(ingested_at) over (partition by customer_id) as latest_ingested_at
    from renamed

)

select
    customer_id,
    company_name,
    contact_name,
    city,
    country,
    batch_id,
    ingested_at
from latest_delivery
where ingested_at = latest_ingested_at
