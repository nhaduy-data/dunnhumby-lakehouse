-- Lay tat ca ho gia dinh xuat hien trong giao dich roi noi them dac diem nhan khau hoc neu co (801/2500 ho).
with tx_households as (
    select distinct household_key
    from {{ ref('stg_silver__transactions') }}
),
demographics as (
    select *
    from {{ ref('stg_silver__households') }}
)
select
    t.household_key,
    case when d.household_key is not null then true else false end as has_demographics,
    d.classification_1,
    d.classification_2,
    d.classification_3,
    d.homeowner_desc,
    d.classification_4,
    d.classification_5,
    d.kid_category_desc
from tx_households t
left join demographics d
    on t.household_key = d.household_key
