-- One row per company that appears in the CRM (customers and prospects).
-- offering and vertical: the most common known value across the company's opportunities (they never conflict in this data).
-- segment: the segment of the company's earliest opportunity that has one.
-- region_key and team_key come from the seed (all Global for now).

with opps as (

    select o.company, b.offering, b.vertical, o.segment, o.created_date
    from {{ ref('stg_pipeline__opportunity') }} o
    join {{ ref('int_offering_backfill') }} b using (opportunity_id)

),

offering_counts as (
    select company, offering, count(*) as n from opps where offering <> 'Unknown' group by company, offering
),
company_offering as (
    select company, offering
    from (select *, row_number() over (partition by company order by n desc, offering) as rn from offering_counts)
    where rn = 1
),

vertical_counts as (
    select company, vertical, count(*) as n from opps where vertical <> 'Unknown' group by company, vertical
),
company_vertical as (
    select company, vertical
    from (select *, row_number() over (partition by company order by n desc, vertical) as rn from vertical_counts)
    where rn = 1
),

company_segment as (
    select company, segment
    from (select company, segment, row_number() over (partition by company order by created_date, segment) as rn
          from opps where segment <> 'Unknown')
    where rn = 1
)

select
    c.company,
    coalesce(co.offering, 'Unknown') as offering,
    coalesce(cv.vertical, 'Unknown') as vertical,
    coalesce(cs.segment, 'Unknown')  as segment,
    coalesce(g.won_deals, 0) > 0     as is_customer,
    coalesce(g.won_deals, 0)         as won_deals,
    g.first_close_date,
    g.first_margin_month,
    r.region_key,
    r.team_key
from (select distinct company from {{ ref('stg_pipeline__opportunity') }}) c
left join company_offering co using (company)
left join company_vertical cv using (company)
left join company_segment cs using (company)
left join {{ ref('int_company_golive') }} g using (company)
cross join (select region_key, team_key from {{ ref('region_team') }} limit 1) r
