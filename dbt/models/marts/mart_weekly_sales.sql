-- Doanh thu theo tuan va nganh hang
select
    f.week_no,
    p.department,
    count(*)                            as line_count,
    count(distinct f.basket_id)         as basket_count,
    count(distinct f.household_key)     as household_count,
    sum(f.quantity)                     as total_quantity,
    round(sum(f.sales_value), 2)        as total_sales_value,
    round(sum(f.retail_disc), 2)        as total_retail_disc,
    round(sum(f.coupon_disc), 2)        as total_coupon_disc
from {{ ref('fact_sales') }} f
join {{ ref('dim_product') }} p
    on f.product_id = p.product_id
group by 1, 2
