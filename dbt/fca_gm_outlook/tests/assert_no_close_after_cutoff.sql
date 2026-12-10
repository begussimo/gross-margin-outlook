-- Fails if a deal closes after the cutoff date set in dbt_project.yml.
select * from {{ ref('stg_pipeline__opportunity') }}
where closed_date > {{ cutoff_date() }}
