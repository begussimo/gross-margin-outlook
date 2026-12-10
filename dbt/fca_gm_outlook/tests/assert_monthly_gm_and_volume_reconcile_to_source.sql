-- Fails if, for any month, the mart's margin or volume differs from the reported total by more than 1 cent,
-- or if a month exists in only one of the two.
with mart as (
    select report_month, sum(gross_margin) as gm, sum(volume) as vol
    from {{ ref('fct_gross_margin_monthly') }}
    group by report_month
),
source as (
    select report_month, sum(cast(gross_margin as double)) as gm, sum(cast(volume as double)) as vol
    from {{ ref('stg_financials__company_month') }}
    group by report_month
)
select coalesce(m.report_month, s.report_month) as report_month, m.gm, s.gm as source_gm, m.vol, s.vol as source_vol
from mart m
full outer join source s on m.report_month = s.report_month
where m.report_month is null
   or s.report_month is null
   or abs(m.gm - s.gm) > 0.01
   or abs(m.vol - s.vol) > 0.01
