-- Cumulative total in mart_discovery_timeline must match fact rows with non-null discovery_year.
with expected as (
    select count(*) as total_rows
    from {{ ref('fact_exoplanets') }}
    where discovery_year is not null
),

actual as (
    select max(cumulative_planets) as total_rows
    from {{ ref('mart_discovery_timeline') }}
)

select
    e.total_rows as expected_total,
    a.total_rows as actual_total
from expected e
cross join actual a
where coalesce(e.total_rows, 0) <> coalesce(a.total_rows, 0)
