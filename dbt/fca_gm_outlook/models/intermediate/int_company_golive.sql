-- One row per company with a won deal: when its first margin appeared versus when its first deal closed.
-- lag_months = first margin month minus first close month. Zero or negative means margin started in or before
-- the close month. It is empty for companies that closed too recently to have margin yet.

with first_deal as (

    select company, closed_date as first_close_date, offering, vertical
    from {{ ref('int_opportunity_sequenced') }}
    where deal_rank = 1

),

first_margin as (

    select company, min(report_month) as first_margin_month
    from {{ ref('stg_financials__company_month') }}
    group by company

),

deals as (

    select company, count(*) as won_deals
    from {{ ref('int_opportunity_sequenced') }}
    group by company

)

select
    d.company,
    d.won_deals,
    f.first_close_date,
    m.first_margin_month,
    (year(m.first_margin_month) - year(f.first_close_date)) * 12
      + month(m.first_margin_month) - month(f.first_close_date) as lag_months
from deals d
join first_deal f using (company)
left join first_margin m using (company)
