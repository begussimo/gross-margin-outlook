-- The pipeline as of the cutoff date, one row per opportunity created by then. Feeds the pipeline hygiene page.
-- snapshot_date is the cutoff. age_months and age_bucket are set for Open deals only.

select
    p.cutoff_date as snapshot_date,
    p.opportunity_id,
    p.company,
    p.stage_asof,
    (p.stage_asof = 'Open') as is_open,
    p.offering,
    p.vertical,
    p.segment,
    c.region_key,
    c.team_key,
    p.expected_gm_1y,
    p.is_value_placeholder,
    p.created_date,
    p.closed_date_asof,
    p.age_months,
    p.age_bucket
from {{ ref('int_pipeline_asof') }} p
join {{ ref('dim_company') }} c on c.company = p.company
