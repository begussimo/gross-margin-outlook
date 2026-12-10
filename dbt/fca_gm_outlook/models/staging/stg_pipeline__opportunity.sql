-- One row per CRM opportunity. Cleans labels, turns "no value" markers into NULL and blanks into 'Unknown'.

with raw as (

    select
        `Opportunity`                                                  as opportunity_id,
        `Company`                                                      as company,
        lower(trim(`Opportunity stage`))                               as stage_raw,
        `Addressable annual volume segment (€)`                        as segment_raw,
        `Offering`                                                     as offering_raw,
        `Vertical`                                                     as vertical_raw,
        trim(`Expected gross margin in 1 year (€)`)                    as expected_gm_raw,
        `Created Date`                                                 as created_raw,
        trim(`Closed Date`)                                            as closed_raw
    from {{ source('adyen_finance_raw', 'pipeline') }}

),

typed as (

    select
        cast(opportunity_id as int) as opportunity_id,
        cast(company as int)        as company,

        case stage_raw
            when 'open'        then 'Open'
            when 'closed won'  then 'Won'
            when 'closed lost' then 'Lost'
        end as stage,

        coalesce(nullif(trim(segment_raw), ''),  'Unknown') as segment,
        coalesce(nullif(trim(offering_raw), ''), 'Unknown') as offering,
        coalesce(nullif(trim(vertical_raw), ''), 'Unknown') as vertical,

        -- "€ -" means no value; otherwise "€1,250.00" -> 1250.00
        case
            when expected_gm_raw in ('€ -', '-', '') then null
            else cast(replace(replace(replace(expected_gm_raw, '€', ''), ',', ''), ' ', '') as decimal(18, 2))
        end as expected_gm_1y,

        to_date(created_raw, 'M/d/yyyy') as created_date,
        -- "-" means not closed yet
        case when closed_raw in ('-', '') then null else to_date(closed_raw, 'M/d/yyyy') end as closed_date
    from raw

)

select
    *,
    -- Open deals mostly carry a placeholder value (median 1,250), so flag values we should not trust:
    -- missing, zero, or a round multiple of 125 below 5,000.
    (
        expected_gm_1y is null
        or expected_gm_1y <= 0
        or (expected_gm_1y < 5000 and expected_gm_1y % 125 = 0)
    ) as is_value_placeholder
from typed
