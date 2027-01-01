select
    f.discovery_year,
    dm.detection_method,
    count(*) as num_planets
from {{ ref('fact_exoplanets') }} f
join {{ ref('dim_detection_method') }} dm on f.detection_method_id = dm.detection_method_id
where f.discovery_year is not null
group by f.discovery_year, dm.detection_method
order by f.discovery_year
