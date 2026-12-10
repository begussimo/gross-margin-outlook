-- Fails if an as-of Open deal has a close date, a closed deal has none, or an Open deal has no age.
select * from {{ ref('int_pipeline_asof') }}
where (stage_asof = 'Open' and (closed_date_asof is not null or age_months is null))
   or (stage_asof <> 'Open' and closed_date_asof is null)
