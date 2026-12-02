with source as (

    select * from {{ source('jaffle', 'orders') }}

),

renamed as (

    select
        cast(ID as int)          as order_id,
        cast(USER_ID as int)     as customer_id,
        cast(ORDER_DATE as date) as order_date,
        STATUS                   as order_status,
        _batch_id                as batch_id,
        _ingested_at             as ingested_at
    from source

),

latest_delivery as (

    -- Bronze keeps every landed batch. Staging shows each order as of its latest delivery.
    select
        *,
        max(ingested_at) over (partition by order_id) as latest_ingested_at
    from renamed

)

select
    order_id,
    customer_id,
    order_date,
    order_status,
    batch_id,
    ingested_at
from latest_delivery
where ingested_at = latest_ingested_at