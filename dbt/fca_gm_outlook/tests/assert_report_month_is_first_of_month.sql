-- Fails if a report month is not the first day of a month.
select * from {{ ref('stg_financials__company_month') }}
where day(report_month) <> 1
