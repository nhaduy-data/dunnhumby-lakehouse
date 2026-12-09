select
    cast(household_key as bigint)   as household_key,
    cast(day as integer)            as day,
    cast(coupon_upc as bigint)      as coupon_upc,
    cast(campaign as bigint)        as campaign
from {{ source('silver', 'coupon_redemptions') }}
