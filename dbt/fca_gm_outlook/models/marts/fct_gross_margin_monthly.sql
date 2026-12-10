-- Realised gross margin and volume, one row per company, deal and month.
-- Both are actuals: the company's reported margin and volume shared among its started deals (see int_deal_gm_allocation).
-- Summing gross_margin or volume over any month gives exactly the reported total.

select
    a.company,
    a.report_month,
    a.opportunity_id,
    a.deal_type,
    a.offering,
    a.vertical,
    c.region_key,
    c.team_key,
    a.share,
    a.allocated_gm     as gross_margin,
    a.allocated_volume as volume
from {{ ref('int_deal_gm_allocation') }} a
join {{ ref('dim_company') }} c on c.company = a.company
