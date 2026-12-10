-- Fails if a company reports margin but has no won opportunity (the two files must tell the same story).
select distinct f.company
from {{ ref('stg_financials__company_month') }} f
left join {{ ref('int_opportunity_sequenced') }} s on s.company = f.company
where s.company is null
