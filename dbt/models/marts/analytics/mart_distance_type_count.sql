select
    dc.sort_order as dist_order,
    dc.distance_category,
    dp.planet_type,
    count(*) as num_planets
from {{ ref('fact_exoplanets') }} f
join {{ ref('dim_distance_category') }} dc on f.distance_category_id = dc.distance_category_id
join {{ ref('dim_planet_type') }} dp on f.planet_type_id = dp.planet_type_id
where dc.distance_category_id <> -1
group by dc.sort_order, dc.distance_category, dp.planet_type
order by dp.planet_type, dc.sort_order
