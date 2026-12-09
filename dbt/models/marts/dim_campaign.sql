select
    campaign,
    description,
    start_day,
    end_day,
    (end_day - start_day + 1) as duration_days
from {{ ref('stg_silver__campaigns') }}
