select 
    product_code,
    price,
    units_sold
from {{ source('silver', 'products') }}
where price > 200000;
