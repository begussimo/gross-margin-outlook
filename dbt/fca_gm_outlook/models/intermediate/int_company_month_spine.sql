-- One row for every company and every month from its first margin month to the last month in the data.
-- Months with no reported margin get 0 and is_filled_month = true. In this data there are none (no churn, no gaps),
-- but the spine is where a real gap or churn would show up.

with company_start as (

    select company, min(report_month) as first_month
    from {{ ref('stg_financials__company_month') }}
    group by company

),

all_months as (

    select explode(sequence(min(report_month), max(report_month), interval 1 month)) as report_month
    from {{ ref('stg_financials__company_month') }}

)

select
    c.company,
    m.report_month,
    coalesce(f.gross_margin, 0) as gross_margin,
    coalesce(f.volume, 0)       as volume,
    (f.company is null)         as is_filled_month
from company_start c
join all_months m
    on m.report_month >= c.first_month
left join {{ ref('stg_financials__company_month') }} f
    on f.company = c.company
   and f.report_month = m.report_month
