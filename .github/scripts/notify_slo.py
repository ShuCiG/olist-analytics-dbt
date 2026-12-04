"""Email the SLOs whose error budget burns too fast, or has recovered (job `notify-slo`, D111),
and a run time curve that left or regained its normal (#432).

The deploy job computes the SLOs (slo_report.py) and hands the flagged ones over as a
job output; this own job holds the SMTP secret, as with notify_schema.py.

Env:
    SLO_ALERTS    JSON list of Status dicts (alerting/slo.py), the deploy job's `alerts`;
                  state `ok` = recovered, any other = burning (one email for each kind);
                  the entry with key `run_time` gets an email of its own
    SMTP_CONN, ALERT_EMAILS, GITHUB_* as in notify_failure.py
"""

import json
import os
import sys
from pathlib import Path

# Repo root: alerting/ is shared with the Airflow alert emails
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from notify_failure import config_error, send

from alerting import slo

PAGES = "https://shucig.github.io/olist-analytics-dbt/slo/"


def main() -> None:
    to = [a.strip() for a in os.environ.get("ALERT_EMAILS", "").split(",") if a.strip()]
    if error := config_error(to, os.environ.get("SMTP_CONN", "")):
        print(f"::error::No SLO email sent: {error}")
        sys.exit(1)
    repo = os.environ["GITHUB_REPOSITORY"]
    run_url = f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/{repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
    entries = json.loads(os.environ.get("SLO_ALERTS") or "[]")
    run_time = next((s for s in entries if s["key"] == "run_time"), None)
    entries = [s for s in entries if s["key"] != "run_time"]
    links = [("Open the SLO page", PAGES), ("Open the run", run_url)]
    footer = f"{repo} · GitHub Actions · recipients: repo variable ALERT_EMAILS"
    emails = [
        slo.email([s for s in entries if s["state"] != "ok"], "[olist prod]", links, footer),
        slo.recovery_email([s for s in entries if s["state"] == "ok"], "[olist prod]", links, footer),
        slo.run_time_email(run_time, "[olist prod]", links, footer),
    ]
    if not any(emails):
        print("Nothing burning, creeping or recovered: no email")
        return
    for built in emails:
        if built:
            subject, html = built
            send(os.environ["SMTP_CONN"], to, subject, html)
            print(f"Sent: {subject}")


if __name__ == "__main__":
    main()
