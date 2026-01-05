{{
    config(
        materialized='table',
        table_type='iceberg',
        format='parquet',
        schema='ecom_silver'
    )
}}

select
    product_code,
    price,
    units_sold
from {{ source('ecom_silver', 'products') }}
where price > 200000
