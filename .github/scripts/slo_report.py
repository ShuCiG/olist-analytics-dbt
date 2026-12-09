"""SLO report of the data product (D111): reads the daily events, computes SLIs, error
budget and burn rate, writes the page for GitHub Pages and the alert list.

Events:
- freshness and quality: `marts.fct_slo_daily` (dbt model on Elementary's run history),
  from BigQuery prod, or from a local DuckDB file for a check on a laptop;
- deploy availability: the CI/CD workflow's runs on main (`gh run list`), completed ones
  that succeeded or failed (cancelled and skipped runs are no events).

Targets and windows: data-product/slo.yaml.

    uv run python .github/scripts/slo_report.py --out _site/slo                      # CD
    uv run python .github/scripts/slo_report.py --out out --duckdb data/olist.duckdb \
        --runs runs.json                                                             # local

Writes <out>/index.html and <out>/data.json. In GitHub Actions it also sets the step
output `alerts` (JSON list of the SLOs that call for an email, for job `notify-slo`):
the flagged ones whose state is new or worse than in `--previous` (the data.json of the
last deploy, a URL or a file), so a state that stays does not repeat the email (#401),
and the ones that were flagged there and are `ok` now (#429). The run time curve
(`marts.fct_run_duration_daily`, #432) adds an entry with key `run_time` when it
starts to creep above its normal, and one when it is back.
"""

import argparse
import importlib.util
import json
import os
import subprocess
import sys
import urllib.request
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from alerting import slo  # noqa: E402

WORKFLOW = "ci-cd.yml"
FACT = "marts.fct_slo_daily"
RUN_TIME = "marts.fct_run_duration_daily"
RUN_TIME_COLUMNS = "run_date, recent_run_seconds, baseline_run_seconds, is_creeping"


def load_site():
    """data-product/ has a hyphen: load slo_site.py by path."""
    path = ROOT / "data-product" / "slo_site.py"
    spec = importlib.util.spec_from_file_location("slo_site", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_previous(source: str | None) -> dict[str, Any] | None:
    """The last published data.json (URL or file); None when absent or unreadable."""
    if not source:
        return None
    try:
        if source.startswith(("http://", "https://")):
            with urllib.request.urlopen(source, timeout=20) as response:
                return json.load(response)
        return json.loads(Path(source).read_text(encoding="utf-8"))
    except Exception as error:  # a truncated response (IncompleteRead) is not an OSError
        print(f"No previous SLO report ({error}): every flagged SLO counts as new")
        return None


def model_rows_bigquery(since: date) -> list[tuple[date, str, int, int]]:
    from google.cloud import bigquery

    project = os.environ.get("GCP_PROJECT_ID", "olist-analytics-dbt-472315")
    client = bigquery.Client(project=project, location="EU")
    query = (
        f"select slo_date, slo, good_events, total_events from `{project}.{FACT}` "
        "where slo_date >= @since"
    )
    config = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("since", "DATE", since)])
    return [(r.slo_date, r.slo, r.good_events, r.total_events) for r in client.query(query, job_config=config).result()]


def model_rows_duckdb(path: str, since: date) -> list[tuple[date, str, int, int]]:
    import duckdb

    con = duckdb.connect(path, read_only=True)
    try:
        return con.execute(
            f"select slo_date, slo, good_events, total_events from {FACT} where slo_date >= ?", [since]
        ).fetchall()
    finally:
        con.close()


def run_time_row_bigquery() -> slo.RunTimeRow | None:
    from google.cloud import bigquery

    project = os.environ.get("GCP_PROJECT_ID", "olist-analytics-dbt-472315")
    client = bigquery.Client(project=project, location="EU")
    query = f"select {RUN_TIME_COLUMNS} from `{project}.{RUN_TIME}` order by run_date desc limit 1"
    return next((tuple(r.values()) for r in client.query(query).result()), None)  # type: ignore[return-value]


def run_time_row_duckdb(path: str) -> slo.RunTimeRow | None:
    import duckdb

    con = duckdb.connect(path, read_only=True)
    try:
        return con.execute(f"select {RUN_TIME_COLUMNS} from {RUN_TIME} order by run_date desc limit 1").fetchone()
    finally:
        con.close()


def deploy_runs(since: date) -> list[dict[str, Any]]:
    out = subprocess.run(
        ["gh", "run", "list", "--workflow", WORKFLOW, "--branch", "main", "--status", "completed",
         "--created", f">={since.isoformat()}", "--limit", "500", "--json", "conclusion,createdAt,url"],
        check=True, capture_output=True, text=True,
    )
    return json.loads(out.stdout)


def deploy_events(runs: list[dict[str, Any]]) -> slo.Daily:
    """Daily (good, total) of the completed runs that succeeded or failed."""
    days: dict[date, list[int]] = {}
    for run in runs:
        if run["conclusion"] not in ("success", "failure"):
            continue
        day = datetime.fromisoformat(run["createdAt"].replace("Z", "+00:00")).astimezone(UTC).date()
        counts = days.setdefault(day, [0, 0])
        counts[0] += run["conclusion"] == "success"
        counts[1] += 1
    return [(day, good, total) for day, (good, total) in sorted(days.items())]


def build_report(
    config: dict[str, Any], rows: list[tuple[date, str, int, int]], runs: list[dict[str, Any]], today: date, now: str,
    run_time: slo.RunTimeRow | None = None,
) -> dict[str, Any]:
    events: dict[str, slo.Daily] = {key: [] for key in config["slos"]}
    for day, key, good, total in rows:
        if key in events:
            events[key].append((day, int(good), int(total)))
    events["deploy_availability"] = deploy_events(runs)
    statuses = [
        slo.evaluate(
            key, meta["title"], float(meta["target"]), events[key], today,
            window_days=config["window_days"], burn_days=config["burn_window_days"], burn_alert=config["burn_alert"],
        )
        for key, meta in config["slos"].items()
    ]
    return {
        "generated_at": now,
        "today": today.isoformat(),
        "slos": [s.as_dict() for s in statuses],
        "alerts": [s.as_dict(daily=False) for s in slo.alerts(statuses)],
        "run_time": slo.run_time_status(run_time),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--duckdb", help="read the model from this DuckDB file instead of BigQuery prod")
    parser.add_argument("--runs", type=Path, help="gh run list JSON instead of calling gh (local check)")
    parser.add_argument("--previous", help="data.json of the last deploy (URL or file): email only new, worse or recovered states")
    parser.add_argument("--today", type=date.fromisoformat, default=datetime.now(UTC).date())
    args = parser.parse_args()

    config = yaml.safe_load((ROOT / "data-product" / "slo.yaml").read_text(encoding="utf-8"))
    since = args.today - timedelta(days=config["window_days"] - 1)
    rows = model_rows_duckdb(args.duckdb, since) if args.duckdb else model_rows_bigquery(since)
    runs = json.loads(args.runs.read_text(encoding="utf-8")) if args.runs else deploy_runs(since)

    run_time = run_time_row_duckdb(args.duckdb) if args.duckdb else run_time_row_bigquery()
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
    report = build_report(config, rows, runs, args.today, now, run_time)
    for s in report["slos"]:
        print(slo.describe(s))
    previous = load_previous(args.previous)
    flagged = slo.new_or_worse(report["alerts"], previous)
    current = [{k: v for k, v in s.items() if k != "daily"} for s in report["slos"]]
    back = slo.recovered(current, previous)
    print(f"{len(report['alerts'])} SLO(s) flagged, {len(flagged)} new or worse, {len(back)} recovered")
    creep = slo.run_time_change(report["run_time"], previous)
    print(f"Run time: {report['run_time']['state']}. {slo.describe_run_time(report['run_time'])}")
    entries = flagged + back + ([creep] if creep else [])
    # The alerts first (#472): the files are the state the next deploy compares with, so they
    # are written only once the alerts exist; a failure from here on leaves no new state behind
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as f:
            f.write(f"alerts={json.dumps(entries, separators=(',', ':'))}\n")
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "data.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    (args.out / "index.html").write_text(load_site().render(report, config), encoding="utf-8")

if __name__ == "__main__":
    main()
