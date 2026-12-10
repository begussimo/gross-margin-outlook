-- One row per calendar month from Jan-2022 to Dec-2028 (actuals and forecast horizon).
-- is_actual is true for months that have reported margin.

select
    month_start,
    year(month_start)                              as year,
    concat('Q', quarter(month_start))              as quarter,
    month(month_start)                             as month_number,
    month_start <= (select max(report_month) from {{ ref('stg_financials__company_month') }}) as is_actual
from (
    select explode(sequence(to_date('2022-01-01'), to_date('2028-12-01'), interval 1 month)) as month_start
)
