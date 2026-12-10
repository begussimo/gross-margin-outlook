-- Fails if a company's first margin month is after the month its first deal closed.
-- In this data margin starts 0, 1 or 2 months before the close month, never after.
select * from {{ ref('int_company_golive') }}
where lag_months > 0
