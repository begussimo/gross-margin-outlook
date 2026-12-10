-- Fails if any margin or volume is negative (there are no refunds in this data).
select * from {{ ref('stg_financials__company_month') }}
where gross_margin < 0 or volume < 0
