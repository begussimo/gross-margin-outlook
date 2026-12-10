-- Fails if a company has two won deals with the same rank.
select company, deal_rank, count(*) as n
from {{ ref('int_opportunity_sequenced') }}
group by company, deal_rank
having count(*) > 1
