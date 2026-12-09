select
    cast(household_key as bigint)   as household_key,
    trim(classification_1)          as classification_1,
    trim(classification_2)          as classification_2,
    trim(classification_3)          as classification_3,
    trim(homeowner_desc)            as homeowner_desc,
    trim(classification_4)          as classification_4,
    trim(classification_5)          as classification_5,
    trim(kid_category_desc)         as kid_category_desc
from {{ source('silver', 'households') }}
