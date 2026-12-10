-- Splits each company's monthly margin across its won deals, so margin can be cut by offering and vertical.
-- In a given month only deals that have already started share the margin, in proportion to expected_gm_1y.
-- A company with one deal gives that deal 100%. Shares add back up to the company's margin every month.

with company_deals as (

    select
        m.company,
        m.report_month,
        m.gross_margin,
        m.volume,
        d.opportunity_id,
        d.deal_type,
        d.offering,
        d.vertical,
        d.expected_gm_1y
    from {{ ref('int_company_month_spine') }} m
    join {{ ref('int_deal_start_month') }} d
        on d.company = m.company
       and d.start_month <= m.report_month
    where not m.is_filled_month

),

with_share as (

    select
        *,
        cast(expected_gm_1y as double)
          / sum(cast(expected_gm_1y as double)) over (partition by company, report_month) as share
    from company_deals

)

select
    company,
    report_month,
    opportunity_id,
    deal_type,
    offering,
    vertical,
    share,
    cast(gross_margin as double) * share as allocated_gm,
    cast(volume as double) * share       as allocated_volume
from with_share
