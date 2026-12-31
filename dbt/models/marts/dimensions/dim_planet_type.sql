select
    cast(-1 as bigint) as planet_type_id,
    'Unknown' as planet_type

union all

select
    cast((hash(lower(trim(planet_type))) % 9007199254740990) + 1 as bigint) as planet_type_id,
    planet_type
from (
    select distinct planet_type
    from {{ ref('stg_nasa_pscomppars') }}
    where planet_type <> 'Unknown'
)
