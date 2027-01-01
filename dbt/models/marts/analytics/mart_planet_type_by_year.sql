select
    f.discovery_year,
    dp.planet_type,
    count(*) as num_planets
from {{ ref('fact_exoplanets') }} f
join {{ ref('dim_planet_type') }} dp on f.planet_type_id = dp.planet_type_id
where f.discovery_year is not null
group by f.discovery_year, dp.planet_type
order by f.discovery_year
