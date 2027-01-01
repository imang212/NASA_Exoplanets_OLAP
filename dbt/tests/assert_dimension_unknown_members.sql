-- Every dimension table must contain exactly one Unknown (-1) sentinel member.
{% set dims = [
    ('dim_planet_type', 'planet_type_id'),
    ('dim_detection_method', 'detection_method_id'),
    ('dim_facility', 'facility_id'),
    ('dim_mass_category', 'mass_category_id'),
    ('dim_distance_category', 'distance_category_id'),
    ('dim_orbit_category', 'orbit_category_id'),
    ('dim_brightness_category', 'brightness_category_id'),
    ('dim_discovery_era', 'discovery_era_id'),
    ('dim_date', 'date_id'),
] %}

{% for dim_name, pk_col in dims %}
select
    '{{ dim_name }}' as dimension_name,
    count(*) filter (where {{ pk_col }} = -1) as unknown_count
from {{ ref(dim_name) }}
having count(*) filter (where {{ pk_col }} = -1) <> 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
