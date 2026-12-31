with yearly as (
    select
        discovery_year,
        count(*) as num_planets
    from {{ ref('fact_exoplanets') }}
    where discovery_year is not null
    group by discovery_year
)

select
    discovery_year,
    num_planets,
    sum(num_planets) over (order by discovery_year) as cumulative_planets,
    round(avg(num_planets) over (
        order by discovery_year
        rows between 2 preceding and current row
    ), 1) as rolling_3yr_avg
from yearly
order by discovery_year
