-- One row per company and report month. Turns the raw text into proper types.
-- "€6,992.68" -> 6992.68 and "6/1/2024" -> 2024-06-01.

select
    cast(`Company` as int)                                                      as company,
    to_date(`Report Month`, 'M/d/yyyy')                                         as report_month,
    cast(replace(replace(trim(`Gross Margin`), '€', ''), ',', '') as decimal(18, 2)) as gross_margin,
    cast(replace(replace(trim(`Volume`), '€', ''), ',', '') as decimal(18, 2))       as volume
from {{ source('adyen_finance_raw', 'financials') }}
