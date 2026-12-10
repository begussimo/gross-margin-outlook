-- Fails if allocating margin to deals loses or adds margin: per company and month the shares must
-- add back to the reported margin (tolerance 1 cent), and no company-month may be missing.
with allocated as (
    select company, report_month, sum(allocated_gm) as allocated_gm
    from {{ ref('int_deal_gm_allocation') }}
    group by company, report_month
)
select coalesce(a.company, f.company) as company, coalesce(a.report_month, f.report_month) as report_month,
       a.allocated_gm, f.gross_margin
from allocated a
full outer join {{ ref('stg_financials__company_month') }} f
    on a.company = f.company and a.report_month = f.report_month
where a.company is null
   or f.company is null
   or abs(a.allocated_gm - cast(f.gross_margin as double)) > 0.01
