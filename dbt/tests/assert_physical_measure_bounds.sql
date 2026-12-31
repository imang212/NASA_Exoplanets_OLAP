-- Physical measures must lie within realistic astronomical bounds.
select
    planet_id,
    planet_name,
    nasa_mass_earth,
    nasa_radius_earth,
    discovery_year
from {{ ref('fact_exoplanets') }}
where (nasa_mass_earth is not null and nasa_mass_earth <= 0)
   or (nasa_radius_earth is not null and nasa_radius_earth <= 0)
   or (discovery_year is not null and discovery_year not between 1988 and 2030)
