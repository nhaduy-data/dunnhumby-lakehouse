-- Grain: 1 dong = 1 san pham trong 1 gio hang, khoa (basket_id, product_id).
-- Incremental theo week_no (xoa va ghi lai dung tuan dang chay de dam bao idempotent).
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='week_no',
        on_schema_change='fail'
    )
}}

{% set target_week = var('week_no', none) %}

select
    concat(cast(basket_id as varchar), '-', cast(product_id as varchar)) as sales_key,
    basket_id,
    product_id,
    household_key,
    store_id,
    day,
    week_no,
    trans_time,
    quantity,
    sales_value,
    retail_disc,
    coupon_disc,
    coupon_match_disc
from {{ ref('stg_silver__transactions') }}
{% if target_week is not none %}
where week_no = {{ target_week | int }}
{% endif %}
