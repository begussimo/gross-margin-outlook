-- Commercial teams and the region they belong to. Only "Global" exists in the case data.
select distinct team_key, region_key from {{ ref('region_team') }}
