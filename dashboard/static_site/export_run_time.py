"""Add the "Run time trend" files to a built static dashboard (#431).

Unlike export_site.py this is operational data, not Olist data: the deploy reads it from
prod (DASHBOARD_BACKEND=bigquery), with the same SQL as the Streamlit page (run_time.py).
On DuckDB only the run times are written (no cost mart there). Without these files the
page hides the section.

    uv run python dashboard/static_site/export_run_time.py <site-dir>
"""

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE)]  # Streamlit-style imports

import export_site  # noqa: E402
import pandas as pd  # noqa: E402
import run_time  # noqa: E402
import warehouse  # noqa: E402


def tables() -> dict[str, pd.DataFrame]:
    built = {"run_time": warehouse.query(run_time.runs_sql())}
    if warehouse.BACKEND == "bigquery":
        built["bytes_billed"] = warehouse.query(run_time.billed_sql())
    # Dates as ISO strings: BigQuery returns a `dbdate` type, DuckDB a datetime64
    return {
        name: frame.assign(run_date=frame["run_date"].astype(str).str[:10])
        for name, frame in built.items()
        if not frame.empty
    }


def build(out: Path) -> None:
    frames = tables()
    export_site.write_parquet(frames, out / "data")
    for name, frame in frames.items():
        print(f"{name}: {len(frame)} days, {frame['run_date'].min()} to {frame['run_date'].max()}")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
