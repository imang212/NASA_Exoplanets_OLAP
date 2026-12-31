select
    dp.planet_type,
    oc.sort_order as orbit_order,
    oc.period_class,
    count(*) as num_planets
from {{ ref('fact_exoplanets') }} f
join {{ ref('dim_planet_type') }} dp on f.planet_type_id = dp.planet_type_id
join {{ ref('dim_orbit_category') }} oc on f.orbit_category_id = oc.orbit_category_id
where oc.orbit_category_id <> -1
group by dp.planet_type, oc.sort_order, oc.period_class
order by dp.planet_type, oc.sort_order
