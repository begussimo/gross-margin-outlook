-- Fails if the snapshot fact and the as-of intermediate disagree on how many deals are open.
select *
from (
    select
        (select count(*) from {{ ref('fct_pipeline_snapshot') }} where is_open) as mart_open,
        (select count(*) from {{ ref('int_pipeline_asof') }} where stage_asof = 'Open') as asof_open
)
where mart_open <> asof_open
