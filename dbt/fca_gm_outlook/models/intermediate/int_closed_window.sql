-- Deals that closed (won or lost) in the last exec_window_months before the cutoff.
-- This is the "current execution" window: the hazards, deal values and creation rates in the notebooks
-- are measured on these deals. cycle_months is the time from created to closed, in 30.4-day months.

with closed as (

    select
        o.opportunity_id,
        o.company,
        o.stage,
        b.offering,
        b.vertical,
        o.segment,
        o.expected_gm_1y,
        o.created_date,
        o.closed_date,
        datediff(o.closed_date, o.created_date) / 30.4 as cycle_months
    from {{ ref('stg_pipeline__opportunity') }} o
    join {{ ref('int_offering_backfill') }} b using (opportunity_id)
    where o.stage in ('Won', 'Lost')
      and o.closed_date >  add_months({{ cutoff_date() }}, -{{ var("exec_window_months") }})
      and o.closed_date <= {{ cutoff_date() }}

)

select
    c.*,
    case
        when cycle_months < 3  then '0-3'
        when cycle_months < 6  then '3-6'
        when cycle_months < 12 then '6-12'
        when cycle_months < 18 then '12-18'
        when cycle_months < 24 then '18-24'
        when cycle_months < 36 then '24-36'
        else '36+'
    end as cycle_bucket,
    s.deal_type
from closed c
left join {{ ref('int_opportunity_sequenced') }} s using (opportunity_id)
