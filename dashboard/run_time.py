"""SQL of the "Run time trend" page, shared by Streamlit (views/platform.py) and the static
page's export (static_site/export_run_time.py), so both show the same numbers."""

import datetime as dt

import warehouse

DAYS = 30
GIB = 1024**3


def since() -> dt.date:
    return dt.date.today() - dt.timedelta(days=DAYS)


def runs_sql() -> str:
    return f"""
        select run_date, runs, avg_run_seconds, max_run_seconds
        from {warehouse.run_duration_table()}
        where run_date >= date '{since().isoformat()}'
        order by run_date
    """


def billed_sql() -> str:
    """BigQuery only: the cost mart has no DuckDB twin."""
    return f"""
        select created_date as run_date, sum(bytes_billed) / {GIB} as gib
        from {warehouse.costs_table()}
        where created_date >= date '{since().isoformat()}'
        group by 1
        order by 1
    """
