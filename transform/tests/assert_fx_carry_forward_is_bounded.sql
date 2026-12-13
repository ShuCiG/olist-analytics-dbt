-- A rate is carried over weekends and bank holidays only: 4 days at most in 2016-2026. A longer
-- carry means raw has a hole (a partial feed answer), which the carry-forward would hide (#479).
select
    date_day,
    rate_date_used
from {{ ref('fct_fx_rates_daily') }}
where {{ dbt.datediff('rate_date_used', 'date_day', 'day') }} > 5
