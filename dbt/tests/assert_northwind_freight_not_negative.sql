-- Data quality: no Northwind order has a negative freight charge. Zero is allowed (free shipping),
-- and so is null (no charge recorded). Returns the offending orders; zero rows passes.

select
    order_id,
    freight
from {{ ref('stg_northwind__orders') }}
where freight < 0
