-- Kiem tra khoa hop thanh (basket_id, product_id) trong fact_sales khong bi trung lap
select
    basket_id,
    product_id,
    count(*) as row_cnt
from {{ ref('fact_sales') }}
group by 1, 2
having count(*) > 1
