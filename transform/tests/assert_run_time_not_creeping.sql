-- The daily run time curve left its normal (#432, D151): the latest day of
-- `fct_run_duration_daily` is flagged. A warning, never a failed deploy; the email
-- comes from the deploy's SLO report, which reads the same flag.
{{ config(severity='warn') }}

with latest as (
    select max(run_date) as latest_date
    from {{ ref('fct_run_duration_daily') }}
)

select
    daily.run_date,
    daily.recent_run_seconds,
    daily.baseline_run_seconds
from {{ ref('fct_run_duration_daily') }} as daily
inner join latest on daily.run_date = latest.latest_date
where daily.is_creeping
