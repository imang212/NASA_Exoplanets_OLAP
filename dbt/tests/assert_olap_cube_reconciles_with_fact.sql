-- OLAP cube grand total must equal the row count of fact_exoplanets.
with fact_total as (
    select count(*) as total_rows
    from {{ ref('fact_exoplanets') }}
),

cube_total as (
    select planet_count as total_rows
    from {{ ref('mart_olap_discovery_cube') }}
    where discovery_era = 'ALL_ERAS'
      and detection_method = 'ALL_METHODS'
      and planet_type = 'ALL_TYPES'
)

select
    f.total_rows as fact_total,
    c.total_rows as cube_total
from fact_total f
cross join cube_total c
where f.total_rows <> c.total_rows
