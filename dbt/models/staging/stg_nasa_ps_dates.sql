with source as (
    select * from {{ source('raw_nasa', 'ps_dates') }}
)
select
    lower(trim(pl_name)) as planet_key,
    trim(pl_name) as planet_name,
    trim(pl_pubdate) as pl_pubdate,
    try_cast(releasedate as date) as release_date,
    _dlt_load_id as dates_dlt_load_id
from source
where pl_name is not null and trim(pl_name) <> ''
qualify row_number() over (
    partition by lower(trim(pl_name))
    order by try_cast(releasedate as date) desc nulls last, _dlt_load_id desc
) = 1