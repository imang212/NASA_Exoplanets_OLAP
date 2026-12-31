select
    dc.sort_order as dist_order,
    dc.distance_category,
    bc.sort_order as bright_order,
    bc.brightness_category,
    count(*) as num_planets
from {{ ref('fact_exoplanets') }} f
join {{ ref('dim_distance_category') }} dc on f.distance_category_id = dc.distance_category_id
join {{ ref('dim_brightness_category') }} bc on f.brightness_category_id = bc.brightness_category_id
where dc.distance_category_id <> -1 and bc.brightness_category_id <> -1
group by dc.sort_order, dc.distance_category, bc.sort_order, bc.brightness_category
order by dc.sort_order, bc.sort_order
