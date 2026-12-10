-- One row per closed opportunity (won or lost): when it closed, how long it took, and what it was worth.
-- Use close month, not created date, for win rates and cycle times: recent created cohorts have not had time to close.

select
    o.opportunity_id,
    o.company,
    o.stage,
    (o.stage = 'Won')                                   as is_won,
    o.deal_type,
    o.offering,
    o.vertical,
    o.segment,
    o.region_key,
    o.team_key,
    o.expected_gm_1y,
    o.created_date,
    o.closed_date,
    date_trunc('month', o.closed_date)                  as close_month,
    datediff(o.closed_date, o.created_date) / 30.4      as cycle_months
from {{ ref('dim_opportunity') }} o
where o.stage in ('Won', 'Lost')
