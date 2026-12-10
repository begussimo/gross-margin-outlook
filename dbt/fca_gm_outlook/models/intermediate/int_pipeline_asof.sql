-- The pipeline as it looked on the cutoff date (var cutoff_date).
-- A deal that closed after the cutoff is Open again. Opportunities created after the cutoff are left out.
-- age_months is the number of calendar months since creation, for Open deals only.

with asof as (

    select
        o.opportunity_id,
        o.company,
        b.offering,
        b.vertical,
        o.segment,
        o.expected_gm_1y,
        o.is_value_placeholder,
        o.created_date,
        case when o.closed_date <= {{ cutoff_date() }} then o.closed_date end as closed_date_asof,
        case
            when o.closed_date <= {{ cutoff_date() }} then o.stage
            else 'Open'
        end as stage_asof
    from {{ ref('stg_pipeline__opportunity') }} o
    join {{ ref('int_offering_backfill') }} b using (opportunity_id)
    where o.created_date <= {{ cutoff_date() }}

),

aged as (

    select
        *,
        case
            when stage_asof = 'Open'
            then (year({{ cutoff_date() }}) - year(created_date)) * 12
                 + month({{ cutoff_date() }}) - month(created_date)
        end as age_months
    from asof

)

select
    *,
    {{ cutoff_date() }} as cutoff_date,
    case
        when age_months is null then null
        when age_months < 3  then lpad(cast(age_months as string), 2, '0')
        when age_months < 6  then '03-05'
        when age_months < 12 then '06-11'
        when age_months < 18 then '12-17'
        when age_months < 24 then '18-23'
        when age_months < 36 then '24-35'
        when age_months < 48 then '36-47'
        else '48+'
    end as age_bucket
from aged
