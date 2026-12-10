-- The month each won deal starts producing margin.
--   First deal : the company's first margin month. If it has no margin yet (it closed in the cutoff month),
--                it starts the month after the cutoff.
--   Upsell     : the month it closed.

select
    s.opportunity_id,
    s.company,
    s.deal_rank,
    s.deal_type,
    s.offering,
    s.vertical,
    s.segment,
    s.expected_gm_1y,
    s.closed_date,
    case
        when s.deal_type = 'upsell' then date_trunc('month', s.closed_date)
        when g.first_margin_month is not null then g.first_margin_month
        else add_months(date_trunc('month', {{ cutoff_date() }}), 1)
    end as start_month,
    (s.deal_type = 'first' and g.first_margin_month is null) as starts_after_cutoff
from {{ ref('int_opportunity_sequenced') }} s
join {{ ref('int_company_golive') }} g using (company)
where s.closed_date <= {{ cutoff_date() }}
