-- So ho nhan va so lan dung coupon theo loai chien dich (tong hop rieng truoc khi join de tranh fan-out)
with campaign_types as (
    select
        description as campaign_type,
        count(distinct campaign) as campaign_count
    from {{ ref('dim_campaign') }}
    group by 1
),
received as (
    select
        c.description as campaign_type,
        count(distinct ch.household_key) as households_received
    from {{ ref('stg_silver__campaign_households') }} ch
    join {{ ref('dim_campaign') }} c
        on ch.campaign = c.campaign
    group by 1
),
redemptions as (
    select
        c.description as campaign_type,
        count(distinct cr.household_key) as households_redeemed,
        count(*) as coupon_redemption_count
    from {{ ref('stg_silver__coupon_redemptions') }} cr
    join {{ ref('dim_campaign') }} c
        on cr.campaign = c.campaign
    group by 1
)
select
    ct.campaign_type,
    ct.campaign_count,
    coalesce(rc.households_received, 0)                                     as households_received,
    coalesce(rd.households_redeemed, 0)                                     as households_redeemed,
    coalesce(rd.coupon_redemption_count, 0)                                 as coupon_redemption_count,
    round(
        cast(coalesce(rd.households_redeemed, 0) as double)
        / nullif(cast(rc.households_received as double), 0e0),
        4
    )                                                                       as household_redemption_rate
from campaign_types ct
left join received rc
    on ct.campaign_type = rc.campaign_type
left join redemptions rd
    on ct.campaign_type = rd.campaign_type
