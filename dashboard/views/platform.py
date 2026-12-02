import datetime as dt

import charts
import streamlit as st
import warehouse
from warehouse import query

DAYS = 30
GIB = 1024**3

st.title("Run time trend")
st.caption(
    f"How long the daily `dbt build` runs took over the last {DAYS} days, from Elementary's "
    "run history (`fct_run_duration_daily`): first node's compile start to last node's end. "
    "The generated feed grows by thousands of orders a day (D116), so a rising line is the "
    "early warning before a timeout or a quota hits. On BigQuery these are the builds of "
    "the prod deploys (the Airflow replay does not build this table). The purchase dates "
    "in the sidebar don't apply here."
)

since = dt.date.today() - dt.timedelta(days=DAYS)
runs = query(f"""
    select run_date, runs, avg_run_seconds, max_run_seconds
    from {warehouse.run_duration_table()}
    where run_date >= date '{since.isoformat()}'
    order by run_date
""")

if runs.empty:
    st.info(f"No timed dbt builds in the last {DAYS} days yet: the next build fills the table.")
    st.stop()

latest = runs.iloc[-1]
c1, c2, c3 = st.columns(3)
c1.metric("Builds", f"{runs['runs'].sum():,.0f}", border=True, help=f"Timed `dbt build` runs, last {DAYS} days")
c2.metric("Latest day, mean", f"{latest['avg_run_seconds'] / 60:.1f} min", border=True)
c3.metric("Longest build", f"{runs['max_run_seconds'].max() / 60:.1f} min", border=True)

st.subheader("Mean build time per day")
charts.line(runs, "avg_run_seconds", "Seconds", ",.0f", x="run_date", x_fmt="%d %b", tip_fmt="%d %B %Y")
st.subheader("Longest build per day")
charts.line(runs, "max_run_seconds", "Seconds", ",.0f", x="run_date", x_fmt="%d %b", tip_fmt="%d %B %Y")

# BigQuery bytes billed per day: the cost mart exists only there
if warehouse.BACKEND == "bigquery":
    billed = query(f"""
        select created_date as run_date, sum(bytes_billed) / {GIB} as gib
        from {warehouse.costs_table()}
        where created_date >= date '{since.isoformat()}'
        group by 1
        order by 1
    """)
    st.subheader("BigQuery bytes billed per day")
    if billed.empty:
        st.info("No dbt jobs in the cost mart for this period yet.")
    else:
        charts.line(billed, "gib", "GiB billed", ",.2f", x="run_date", x_fmt="%d %b", tip_fmt="%d %B %Y")
        st.caption("All dbt jobs of the day (prod deploys, the Airflow replay and pull requests).")
