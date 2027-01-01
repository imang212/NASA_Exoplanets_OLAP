-- Banded category seed dimensions must stay low-cardinality, uniquely ordered, and have Unknown at sort_order = 0.
{% set banded_dims = [
    ('dim_mass_category', 'mass_category_id'),
    ('dim_distance_category', 'distance_category_id'),
    ('dim_orbit_category', 'orbit_category_id'),
    ('dim_brightness_category', 'brightness_category_id'),
    ('dim_discovery_era', 'discovery_era_id'),
] %}

{% for dim_name, pk_col in banded_dims %}
select
    '{{ dim_name }}' as dimension_name,
    count(*) as row_count,
    count(distinct sort_order) as distinct_orders,
    min(sort_order) filter (where {{ pk_col }} = -1) as unknown_sort_order
from {{ ref(dim_name) }}
having count(*) > 10
    or count(*) <> count(distinct sort_order)
    or min(sort_order) filter (where {{ pk_col }} = -1) <> 0
{% if not loop.last %}union all{% endif %}
{% endfor %}
