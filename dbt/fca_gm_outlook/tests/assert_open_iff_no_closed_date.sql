-- Fails if an Open opportunity has a close date, or a closed one has none.
select * from {{ ref('stg_pipeline__opportunity') }}
where (stage = 'Open' and closed_date is not null)
   or (stage <> 'Open' and closed_date is null)
