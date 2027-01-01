{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='planet_id',
        on_schema_change='sync_all_columns'
    )
}}

with planets as (
    select * from {{ ref('stg_nasa_pscomppars') }}
),

dates as (
    select * from {{ ref('stg_nasa_ps_dates') }}
),

source_joined as (
    select
        p.planet_id,
        p.planet_name,
        p.hostname,
        p.discovery_year,
        -- Foreign keys (never NULL; Unknown maps to -1)
        coalesce(pt.planet_type_id, -1) as planet_type_id,
        coalesce(dm.detection_method_id, -1) as detection_method_id,
        coalesce(df.facility_id, -1) as facility_id,
        coalesce(mc.mass_category_id, -1) as mass_category_id,
        coalesce(dc.distance_category_id, -1) as distance_category_id,
        coalesce(oc.orbit_category_id, -1) as orbit_category_id,
        coalesce(bc.brightness_category_id, -1) as brightness_category_id,
        coalesce(de.discovery_era_id, -1) as discovery_era_id,
        coalesce(dt.date_id, -1) as release_date_id,
        -- Numeric measures
        p.distance_ly,
        p.stellar_magnitude,
        p.orbital_period_days,
        p.nasa_mass_earth,
        p.nasa_radius_earth,
        p.nasa_semi_major_axis,
        p.nasa_insolation,
        p.nasa_eq_temp,
        p.star_count,
        p.planet_count,
        -- Lineage tracking for incremental merge
        p.dlt_load_id,
        coalesce(d.dates_dlt_load_id, '') as dates_dlt_load_id
    from planets p
    left join dates d
        on p.planet_key = d.planet_key
    left join {{ ref('dim_planet_type') }} pt
        on p.planet_type = pt.planet_type
    left join {{ ref('dim_detection_method') }} dm
        on p.detection_method = dm.detection_method
    left join {{ ref('dim_facility') }} df
        on p.discovery_facility = df.discovery_facility
    left join {{ ref('dim_mass_category') }} mc
        on p.mass_code = mc.mass_code
    left join {{ ref('dim_distance_category') }} dc
        on p.distance_code = dc.distance_code
    left join {{ ref('dim_orbit_category') }} oc
        on p.orbit_code = oc.orbit_code
    left join {{ ref('dim_brightness_category') }} bc
        on p.brightness_code = bc.brightness_code
    left join {{ ref('dim_discovery_era') }} de
        on p.era_code = de.era_code
    left join {{ ref('dim_date') }} dt
        on d.release_date = dt.date
)

select * from source_joined
{% if is_incremental() %}
where
    dlt_load_id > coalesce((select max(dlt_load_id) from {{ this }}), '')
    or dates_dlt_load_id > coalesce((select max(dates_dlt_load_id) from {{ this }}), '')
{% endif %}
