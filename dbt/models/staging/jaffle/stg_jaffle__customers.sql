with source as (

    select * from {{ source('jaffle', 'customers') }}

),

renamed as (

    select
        cast(ID as int)  as customer_id,
        FIRST_NAME       as first_name,
        LAST_NAME        as last_name,
        _batch_id        as batch_id,
        _ingested_at     as ingested_at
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
    first_name,
    last_name,
    batch_id,
    ingested_at
from latest_delivery
where ingested_at = latest_ingested_at
