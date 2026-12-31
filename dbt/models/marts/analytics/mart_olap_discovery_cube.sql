select
    coalesce(de.discovery_era, 'ALL_ERAS') as discovery_era,
    coalesce(dm.detection_method, 'ALL_METHODS') as detection_method,
    coalesce(dp.planet_type, 'ALL_TYPES') as planet_type,
    count(*) as planet_count,
    round(median(f.nasa_mass_earth), 2) as median_mass_earth,
    round(median(f.nasa_radius_earth), 2) as median_radius_earth,
    round(median(f.orbital_period_days), 2) as median_orbit_days
from {{ ref('fact_exoplanets') }} f
join {{ ref('dim_discovery_era') }} de on f.discovery_era_id = de.discovery_era_id
join {{ ref('dim_detection_method') }} dm on f.detection_method_id = dm.detection_method_id
join {{ ref('dim_planet_type') }} dp on f.planet_type_id = dp.planet_type_id
group by cube (de.discovery_era, dm.detection_method, dp.planet_type)
order by planet_count desc
