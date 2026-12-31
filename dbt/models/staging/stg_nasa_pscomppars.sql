with source as (select * from {{ source('raw_nasa', 'pscomppars') }}),
cleaned as (
    select
        md5(lower(trim(pl_name))) as planet_id,
        lower(trim(pl_name)) as planet_key,
        trim(pl_name) as planet_name,
        trim(hostname) as hostname,
        coalesce(trim(discoverymethod), 'Unknown') as detection_method,
        coalesce(trim(disc_facility), 'Unknown') as discovery_facility,
        try_cast(disc_year as integer) as discovery_year,
        -- Convert NASA distance from parsecs (pc) to light years (ly)
        try_cast(sy_dist as double) * 3.26156 as distance_ly,
        coalesce(try_cast(sy_vmag as double), try_cast(sy_gaiamag as double)) as stellar_magnitude,
        try_cast(pl_orbper as double) as orbital_period_days,
        try_cast(pl_bmasse as double) as nasa_mass_earth,
        try_cast(pl_rade as double) as nasa_radius_earth,
        try_cast(pl_orbsmax as double) as nasa_semi_major_axis,
        try_cast(pl_insol as double) as nasa_insolation,
        try_cast(pl_eqt as double) as nasa_eq_temp,
        st_spectype,
        try_cast(st_teff as double) as st_teff,
        try_cast(st_rad as double) as st_rad,
        try_cast(st_mass as double) as st_mass,
        try_cast(sy_snum as integer) as star_count,
        try_cast(sy_pnum as integer) as planet_count,
        _dlt_load_id as dlt_load_id
    from source
    where pl_name is not null and trim(pl_name) <> ''
)
select
    *,
    -- Derive canonical NASA-style planet types from radius (R⊕) with mass (M⊕) fallback
    case
        when nasa_radius_earth is not null then
            case
                when nasa_radius_earth < 1.25 then 'Terrestrial'
                when nasa_radius_earth < 2.0  then 'Super Earth'
                when nasa_radius_earth < 6.0  then 'Neptune-like'
                else 'Gas Giant'
            end
        when nasa_mass_earth is not null then
            case
                when nasa_mass_earth < 2.0  then 'Terrestrial'
                when nasa_mass_earth < 10.0 then 'Super Earth'
                when nasa_mass_earth < 50.0 then 'Neptune-like'
                else 'Gas Giant'
            end
        else 'Unknown'
    end as planet_type,
    case
        when nasa_mass_earth is null then 'UNKNOWN'
        when nasa_mass_earth < 2 then 'SUB_EARTH_EARTH'
        when nasa_mass_earth < 10 then 'SUPER_EARTH'
        when nasa_mass_earth < 50 then 'NEPTUNE_LIKE'
        when nasa_mass_earth < 300 then 'SATURN_JUPITER'
        else 'SUPER_JUPITER'
    end as mass_code,
    case
        when distance_ly is null then 'UNKNOWN'
        when distance_ly < 10 then 'VERY_CLOSE'
        when distance_ly < 100 then 'CLOSE'
        when distance_ly < 1000 then 'MEDIUM'
        else 'FAR'
    end as distance_code,
    case
        when orbital_period_days is null then 'UNKNOWN'
        when orbital_period_days < 10 then 'VERY_SHORT'
        when orbital_period_days < 100 then 'SHORT'
        when orbital_period_days < 1000 then 'MODERATE'
        else 'LONG'
    end as orbit_code,
    case
        when stellar_magnitude is null then 'UNKNOWN'
        when stellar_magnitude < 5 then 'VERY_BRIGHT'
        when stellar_magnitude < 10 then 'BRIGHT'
        when stellar_magnitude < 15 then 'DIM'
        else 'VERY_DIM'
    end as brightness_code,
    case
        when discovery_year is null then 'UNKNOWN'
        when discovery_year < 2000 then 'PRE_2000'
        when discovery_year < 2010 then 'EARLY_2000S'
        when discovery_year < 2020 then 'KEPLER_ERA'
        else 'MODERN_ERA'
    end as era_code
from cleaned
qualify row_number() over (
    partition by planet_key
    order by dlt_load_id desc
) = 1
