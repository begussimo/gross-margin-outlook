-- One row per opportunity, with cleaned and back-filled attributes and, for won deals, first/upsell.

select
    o.opportunity_id,
    o.company,
    o.stage,
    o.segment,
    b.offering,
    b.vertical,
    o.expected_gm_1y,
    o.is_value_placeholder,
    o.created_date,
    o.closed_date,
    s.deal_rank,
    s.deal_type,
    c.region_key,
    c.team_key
from {{ ref('stg_pipeline__opportunity') }} o
join {{ ref('int_offering_backfill') }} b using (opportunity_id)
left join {{ ref('int_opportunity_sequenced') }} s using (opportunity_id)
join {{ ref('dim_company') }} c on c.company = o.company
