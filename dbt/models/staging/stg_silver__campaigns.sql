select
    cast(campaign as bigint)    as campaign,
    trim(description)           as description,
    cast(start_day as integer)  as start_day,
    cast(end_day as integer)    as end_day
from {{ source('silver', 'campaigns') }}
