-- Regions. Only "Global" exists in the case data; real Salesforce regions replace the seed later.
select distinct region_key from {{ ref('region_team') }}
