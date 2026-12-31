select
    cast(-1 as bigint) as facility_id,
    'Unknown' as discovery_facility

union all

select
    cast((hash(lower(trim(discovery_facility))) % 9007199254740990) + 1 as bigint) as facility_id,
    discovery_facility
from (
    select distinct discovery_facility
    from {{ ref('stg_nasa_pscomppars') }}
    where discovery_facility <> 'Unknown'
)
