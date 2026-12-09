select
    cast(product_id as bigint)                                  as product_id,
    cast(manufacturer as bigint)                                as manufacturer,
    coalesce(nullif(trim(department), ''), 'UNKNOWN')           as department,
    trim(brand)                                                 as brand,
    trim(commodity_desc)                                        as commodity_desc,
    trim(sub_commodity_desc)                                    as sub_commodity_desc,
    coalesce(nullif(trim(curr_size_of_product), ''), '')        as curr_size_of_product
from {{ source('silver', 'products') }}
