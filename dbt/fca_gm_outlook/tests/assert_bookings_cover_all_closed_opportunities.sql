-- Fails if the bookings table misses a closed opportunity or contains an open one.
select coalesce(b.opportunity_id, o.opportunity_id) as opportunity_id
from {{ ref('fct_bookings') }} b
full outer join (select opportunity_id from {{ ref('stg_pipeline__opportunity') }} where stage in ('Won', 'Lost')) o
    on b.opportunity_id = o.opportunity_id
where b.opportunity_id is null or o.opportunity_id is null
