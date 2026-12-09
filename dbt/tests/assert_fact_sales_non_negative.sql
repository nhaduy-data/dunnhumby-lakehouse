-- Kiem tra so luong va doanh thu khong am, retail_disc khong duong trong fact_sales
select
    sales_key,
    week_no,
    quantity,
    sales_value,
    retail_disc
from {{ ref('fact_sales') }}
where quantity < 0
   or sales_value < 0
   or retail_disc > 0
