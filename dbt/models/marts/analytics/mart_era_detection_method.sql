select
    de.sort_order as era_order,
    de.discovery_era,
    dm.detection_method,
    count(*) as num_planets
from {{ ref('fact_exoplanets') }} f
join {{ ref('dim_discovery_era') }} de on f.discovery_era_id = de.discovery_era_id
join {{ ref('dim_detection_method') }} dm on f.detection_method_id = dm.detection_method_id
where de.discovery_era_id <> -1
group by de.sort_order, de.discovery_era, dm.detection_method
order by de.sort_order, num_planets desc
