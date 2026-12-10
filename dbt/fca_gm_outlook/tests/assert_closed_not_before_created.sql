-- Fails if an opportunity closed before it was created.
select * from {{ ref('stg_pipeline__opportunity') }}
where closed_date < created_date
