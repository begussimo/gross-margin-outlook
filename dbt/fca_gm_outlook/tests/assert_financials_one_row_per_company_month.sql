-- Fails if a company has two rows for the same month.
select company, report_month, count(*) as n
from {{ ref('stg_financials__company_month') }}
group by company, report_month
having count(*) > 1
