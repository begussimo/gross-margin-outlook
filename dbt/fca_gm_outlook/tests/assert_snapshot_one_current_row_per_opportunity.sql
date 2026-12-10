-- Fails if an opportunity has more than one current snapshot row, or if the current rows
-- do not cover exactly the opportunities in staging.
with current_rows as (
    select opportunity_id, count(*) as n
    from {{ ref('snapshot_opportunity') }}
    where dbt_valid_to is null
    group by opportunity_id
)
select coalesce(c.opportunity_id, s.opportunity_id) as opportunity_id, c.n
from current_rows c
full outer join {{ ref('stg_pipeline__opportunity') }} s using (opportunity_id)
where c.opportunity_id is null or s.opportunity_id is null or c.n <> 1
