-- Chi tieu moi ho moi tuan
select
    f.week_no,
    f.household_key,
    h.has_demographics,
    count(distinct f.basket_id)     as basket_count,
    count(*)                        as line_count,
    sum(f.quantity)                 as total_quantity,
    round(sum(f.sales_value), 2)    as total_sales_value,
    round(sum(f.coupon_disc), 2)    as total_coupon_disc
from {{ ref('fact_sales') }} f
join {{ ref('dim_household') }} h
    on f.household_key = h.household_key
group by 1, 2, 3
