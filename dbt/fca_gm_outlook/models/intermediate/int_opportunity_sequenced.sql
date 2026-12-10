-- Won deals only, numbered per company in the order they closed.
-- Deal 1 is the first deal (new customer). Deal 2, 3, 4 are upsells to an existing customer.

with won as (

    select o.*, b.offering as offering_filled, b.vertical as vertical_filled
    from {{ ref('stg_pipeline__opportunity') }} o
    join {{ ref('int_offering_backfill') }} b using (opportunity_id)
    where o.stage = 'Won'

),

numbered as (

    select
        *,
        row_number() over (partition by company order by closed_date, opportunity_id) as deal_rank
    from won

)

select
    opportunity_id,
    company,
    deal_rank,
    case when deal_rank = 1 then 'first' else 'upsell' end as deal_type,
    offering_filled  as offering,
    vertical_filled  as vertical,
    segment,
    expected_gm_1y,
    created_date,
    closed_date,
    -- calendar months between this deal's close and the company's first close
    (year(closed_date) - year(min(closed_date) over (partition by company))) * 12
      + month(closed_date) - month(min(closed_date) over (partition by company)) as months_since_first_close
from numbered
