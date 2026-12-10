{{ config(severity='warn') }}
-- Warns if any company has a month with no reported margin (a gap or churn). None in this data.
select * from {{ ref('int_company_month_spine') }}
where is_filled_month
