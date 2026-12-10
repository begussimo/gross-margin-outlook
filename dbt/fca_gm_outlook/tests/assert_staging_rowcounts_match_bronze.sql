-- Fails if staging lost or gained rows compared with the raw tables.
with counts as (
    select 'financials' as model, (select count(*) from {{ ref('stg_financials__company_month') }}) as staged,
                                   (select count(*) from {{ source('adyen_finance_raw', 'financials') }}) as raw
    union all
    select 'pipeline',            (select count(*) from {{ ref('stg_pipeline__opportunity') }}),
                                   (select count(*) from {{ source('adyen_finance_raw', 'pipeline') }})
)
select * from counts where staged <> raw
