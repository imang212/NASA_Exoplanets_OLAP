select
    -1 as date_id,
    cast(null as date) as date,
    cast(null as integer) as year,
    cast(null as integer) as quarter,
    cast(null as integer) as month,
    'Unknown' as month_name,
    cast(null as integer) as day,
    'Unknown' as weekday_name

union all

select
    cast(strftime(release_date, '%Y%m%d') as integer) as date_id,
    release_date as date,
    cast(date_part('year', release_date) as integer) as year,
    cast(date_part('quarter', release_date) as integer) as quarter,
    cast(date_part('month', release_date) as integer) as month,
    strftime(release_date, '%B') as month_name,
    cast(date_part('day', release_date) as integer) as day,
    strftime(release_date, '%A') as weekday_name
from (
    select distinct release_date
    from {{ ref('stg_nasa_ps_dates') }}
    where release_date is not null
    order by release_date
)
