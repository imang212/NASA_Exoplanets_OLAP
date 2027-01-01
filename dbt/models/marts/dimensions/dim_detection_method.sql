select
    cast(-1 as bigint) as detection_method_id,
    'Unknown' as detection_method

union all

select
    cast((hash(lower(trim(detection_method))) % 9007199254740990) + 1 as bigint) as detection_method_id,
    detection_method
from (
    select distinct detection_method
    from {{ ref('stg_nasa_pscomppars') }}
    where detection_method <> 'Unknown'
)
