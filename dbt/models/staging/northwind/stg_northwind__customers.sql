with source as (

    -- The ingestion apply step keeps one row per customer (feeds/northwind_customers.yml,
    -- docs/patterns.md), so staging doesn't re-derive the latest delivery here.
    select * from {{ source('northwind_current', 'customers') }}

),

renamed as (

    select
        CustomerID   as customer_id,
        CompanyName  as company_name,
        ContactName  as contact_name,
        City         as city,
        Country      as country,
        _batch_id    as batch_id,
        _applied_at  as applied_at
    from source

)

select * from renamed
