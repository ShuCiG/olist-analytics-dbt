-- Grain: one row per day (UTC) of `dbt build` runs with how long they took, from the
-- run history Elementary keeps (D38). A run's wall time = from the first node's
-- compile start to the last node's execution end (real clock; `run_started_at` of
-- the invocation is on the as-of clock, D38, so it cannot be used).
-- Trend of the daily run time as the generated feed grows (D116, #342); the bytes
-- billed per day come from `fct_dbt_job_costs` on BigQuery (the dashboard cost page).
-- Slow creep (#432, D151): the median of the longest build of the last 7 days with
-- builds against the same median of up to 28 such days before them (at least 7).
-- `is_creeping` = more than 15 % and at least 10 s above that baseline.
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
,

daily as (
    select
        run_date,
        cast(count(*) as {{ dbt.type_bigint() }}) as runs,
        {{ to_float('avg(run_seconds)') }} as avg_run_seconds,
        cast(max(run_seconds) as {{ dbt.type_bigint() }}) as max_run_seconds
    from durations
    group by run_date
),

numbered as (
    select
        run_date,
        max_run_seconds,
        row_number() over (order by run_date) as day_no
    from daily
),

-- every day with the days before it that belong to its two windows
windows as (
    select
        this_day.run_date,
        case when this_day.day_no - earlier.day_no < 7 then 'recent' else 'baseline' end
            as window_name,
        earlier.max_run_seconds
    from numbered as this_day
    inner join numbered as earlier
        on earlier.day_no between this_day.day_no - 34 and this_day.day_no
),

ranked as (
    select
        run_date,
        window_name,
        max_run_seconds,
        row_number() over (
            partition by run_date, window_name order by max_run_seconds
        ) as position_no,
        count(*) over (partition by run_date, window_name) as window_days
    from windows
),

-- the median: the middle value, or the mean of the two middle ones
medians as (
    select
        run_date,
        window_name,
        max(window_days) as window_days,
        {{ to_float('avg(max_run_seconds)') }} as median_seconds
    from ranked
    where position_no * 2 between window_days and window_days + 2
    group by run_date, window_name
),

compared as (
    select
        daily.run_date,
        daily.runs,
        daily.avg_run_seconds,
        daily.max_run_seconds,
        recent.median_seconds as recent_run_seconds,
        baseline.median_seconds as baseline_run_seconds
    from daily
    inner join medians as recent
        on daily.run_date = recent.run_date and recent.window_name = 'recent'
    left join medians as baseline
        on
            daily.run_date = baseline.run_date
            and baseline.window_name = 'baseline'
            and baseline.window_days >= 7
)

select
    run_date,
    runs,
    avg_run_seconds,
    max_run_seconds,
    recent_run_seconds,
    baseline_run_seconds,
    coalesce(
        recent_run_seconds > baseline_run_seconds * 1.15
        and recent_run_seconds - baseline_run_seconds >= 10,
        false
    ) as is_creeping
from compared
