-- Fills a blank (Unknown) offering or vertical with the most common value on the same company's other opportunities.
-- If the company has no other opportunity with a known value, it stays Unknown.

with known_offering as (

    select company, offering, count(*) as n
    from {{ ref('stg_pipeline__opportunity') }}
    where offering <> 'Unknown'
    group by company, offering

),

company_offering as (

    select company, offering
    from (
        select company, offering,
               row_number() over (partition by company order by n desc, offering) as rn
        from known_offering
    )
    where rn = 1

),

known_vertical as (

    select company, vertical, count(*) as n
    from {{ ref('stg_pipeline__opportunity') }}
    where vertical <> 'Unknown'
    group by company, vertical

),

company_vertical as (

    select company, vertical
    from (
        select company, vertical,
               row_number() over (partition by company order by n desc, vertical) as rn
        from known_vertical
    )
    where rn = 1

)

select
    o.opportunity_id,
    o.company,
    case when o.offering = 'Unknown' then coalesce(co.offering, 'Unknown') else o.offering end as offering,
    case when o.vertical = 'Unknown' then coalesce(cv.vertical, 'Unknown') else o.vertical end as vertical,
    (o.offering = 'Unknown' and co.offering is not null) as offering_was_filled,
    (o.vertical = 'Unknown' and cv.vertical is not null) as vertical_was_filled
from {{ ref('stg_pipeline__opportunity') }} o
left join company_offering co on co.company = o.company
left join company_vertical cv on cv.company = o.company
