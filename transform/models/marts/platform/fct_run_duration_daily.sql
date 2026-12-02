-- Grain: one row per day (UTC) of `dbt build` runs with how long they took, from the
-- run history Elementary keeps (D38). A run's wall time = from the first node's
-- compile start to the last node's execution end (real clock; `run_started_at` of
-- the invocation is on the as-of clock, D38, so it cannot be used).
-- Trend of the daily run time as the generated feed grows (D116, #342); the bytes
-- billed per day come from `fct_dbt_job_costs` on BigQuery (the dashboard cost page).
-- Rebuilt in full on every deploy (the history is small); enabled on every target
-- although the platform folder is off by default: it reads only Elementary's tables.
{{ config(enabled=true) }}

with builds as (
    select invocation_id
    from {{ ref('elementary', 'dbt_invocations') }}
    where command = 'build'
),

run_times as (
    select
        run_results.invocation_id,
        min(cast(run_results.compile_started_at as timestamp)) as started_at,
        max(cast(run_results.execute_completed_at as timestamp)) as finished_at
    from {{ ref('elementary', 'dbt_run_results') }} as run_results
    inner join builds on run_results.invocation_id = builds.invocation_id
    where
        run_results.compile_started_at is not null
        and run_results.execute_completed_at is not null
    group by run_results.invocation_id
),

durations as (
    select
        cast(started_at as date) as run_date,
        {{ dbt.datediff('started_at', 'finished_at', 'second') }}
            as run_seconds
    from run_times
)

select
    run_date,
    cast(count(*) as {{ dbt.type_bigint() }}) as runs,
    {{ to_float('avg(run_seconds)') }} as avg_run_seconds,
    cast(max(run_seconds) as {{ dbt.type_bigint() }}) as max_run_seconds
from durations
group by run_date
