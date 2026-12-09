select
    cast(basket_id as bigint)           as basket_id,
    cast(product_id as bigint)          as product_id,
    cast(household_key as bigint)       as household_key,
    cast(store_id as bigint)            as store_id,
    cast(day as integer)                as day,
    cast(week_no as integer)            as week_no,
    trim(cast(trans_time as varchar))   as trans_time,
    cast(quantity as bigint)            as quantity,
    cast(sales_value as double)         as sales_value,
    cast(retail_disc as double)         as retail_disc,
    cast(coupon_disc as double)         as coupon_disc,
    cast(coupon_match_disc as double)   as coupon_match_disc
from {{ source('silver', 'transactions') }}
