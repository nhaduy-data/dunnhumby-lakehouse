select
    cast(household_key as bigint)   as household_key,
    cast(campaign as bigint)        as campaign,
    trim(description)               as description
from {{ source('silver', 'campaign_households') }}
