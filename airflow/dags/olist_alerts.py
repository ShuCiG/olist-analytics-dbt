"""Email reports for the olist ELT DAGs (D28): run failed, fresh data, stale data,
new source columns (D61).

- Recipients: Airflow Variable `olist_alert_emails` (comma-separated, edit in the UI
  under Admin → Variables; no redeploy).
- Stale threshold: Variable `olist_stale_after_hours` (default 24 = the olist
  source's `warn_after` in sources.yml).
- Metric drivers (D110): the `metric_drivers` task checks revenue, orders, average order
  value and late delivery rate, latest month vs the one before. Variables
  `olist_metric_drift_threshold` (default 0.10, |relative change|) and
  `olist_metric_drift_min_orders` (default 100, orders in the earlier month).
- Last STALE email per DAG: Variable `olist_stale_reminded_at_<warehouse>` (set by
  the `report` task, UTC ISO time), so the reminder goes out about once a day
  whatever hours the machine runs.
- Transport: connection `smtp_default`. docker-compose points it at Mailpit (UI on
  :8025); a real SMTP server goes in airflow/.env (`SMTP_CONN`, see .env.example).

One report per run at most: failures come from the DAG's `on_failure_callback` (not
per task: a dbt failure fails the producer and the failed node's sensors), with the
failed task, its error and log tail; the rest from the `report` task. A load that
added source columns, or found raw columns missing from the source, also gets a
SCHEMA email from the `schema_report` task.

This module is the Airflow side (context, XCom, Variables, SMTP); what the emails
say is decided in alerting/airflow_emails.py (unit-tested, no Airflow imports).
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from airflow.configuration import conf
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.sdk import Variable

# Repo root (in the image): the alerting package is shared with the CI failure email
sys.path.insert(0, "/opt/project")
from alerting import airflow_emails

RECIPIENTS_VAR = "olist_alert_emails"
DEFAULT_RECIPIENTS = "data-team@olist.local"  # caught by Mailpit
STALE_AFTER_VAR = "olist_stale_after_hours"
DEFAULT_STALE_AFTER_HOURS = 24
REMINDED_AT_VAR = "olist_stale_reminded_at_{warehouse}"
# Durations (s) of the last runs, per warehouse and kind (dbt built / idle): the duration SLO (#341)
DURATIONS_VAR = "olist_run_seconds_{warehouse}_{kind}"
# Built by airflow-init (`dbt parse`): test descriptions for the emails
DBT_MANIFEST = "/opt/project/transform/target_airflow/manifest.json"


def _log_dir() -> Path:
    """Task logs: JSON lines in the shared logs volume, readable from the
    dag-processor that runs the DAG callback."""
    return Path(conf.get("logging", "base_log_folder"))


def _send(email: airflow_emails.Email) -> None:
    with SmtpHook() as smtp:
        smtp.send_email_smtp(
            to=Variable.get(RECIPIENTS_VAR, default=DEFAULT_RECIPIENTS),
            subject=email.subject,
            html_content=email.html,
        )


def on_dag_failure(context) -> None:
    """DAG-level failure email (`on_failure_callback`): see airflow_emails.failure_email."""
    ti = context.get("ti")
    email = airflow_emails.failure_email(
        dag_id=context["dag"].dag_id,
        run_id=context["run_id"],
        task_id=ti.task_id if ti is not None else None,
        try_number=ti.try_number if ti is not None else 0,
        params=dict(context.get("params") or {}),
        reason=context.get("reason"),
        log_dir=_log_dir(),
        manifest=DBT_MANIFEST,
    )
    _send(email)
    print(f"email: FAILED {email.subject} | {email.detail}")


def _drivers(raw: str | None) -> dict | None:
    """The metric_drivers task's JSON line; None when it was skipped, failed or printed junk."""
    try:
        return json.loads(raw) if raw else None
    except ValueError:
        return None


def report(ti, dag_run, warehouse: str) -> dict[str, object]:
    """Email the run's outcome: fresh data, or a stale-data warning about once a day.

    Runs after dbt succeeded or was skipped (trigger rule `none_failed`). Reads the
    feed status that `pipeline.py` prints as dlt_ingest's last line (XCom).
    Returns what it decided, for the task's XCom / log.
    """
    reminded_var = REMINDED_AT_VAR.format(warehouse=warehouse)
    reminded_at = Variable.get(reminded_var, default=None)
    now = datetime.now(UTC)
    built = bool(ti.xcom_pull(task_ids="has_new_orders"))
    # An idle run (nothing to build, ~2 min) and a full one (~12 min) are compared with their own kind
    durations_var = DURATIONS_VAR.format(warehouse=warehouse, kind="built" if built else "idle")
    history = [float(x) for x in json.loads(Variable.get(durations_var, default="[]"))]
    elapsed_s = (now - dag_run.start_date).total_seconds()
    email, age_h = airflow_emails.report_email(
        warehouse=warehouse,
        run_id=dag_run.run_id,
        status=json.loads(ti.xcom_pull(task_ids="dlt_ingest")),
        dbt_built=built,
        now=now,
        stale_after=float(Variable.get(STALE_AFTER_VAR, default=DEFAULT_STALE_AFTER_HOURS)),
        log_dir=_log_dir(),
        manifest=DBT_MANIFEST,
        reminded_at=datetime.fromisoformat(reminded_at) if reminded_at else None,
        drivers=_drivers(ti.xcom_pull(task_ids="metric_drivers")),
        elapsed_s=elapsed_s,
        typical_s=airflow_emails.typical_seconds(history),
    )
    history = [*history, round(elapsed_s)][-airflow_emails.KEEP_RUNS :]
    Variable.set(durations_var, json.dumps(history), description="Last run durations in s (olist_alerts.report)")
    if email:
        _send(email)
        if email.kind == "STALE":
            Variable.set(reminded_var, now.isoformat(), description="Last STALE email (olist_alerts.report)")
    print(f"email: {email.kind} {email.subject}" if email else "email: none")
    return {"email": email.kind if email else "none", "hours_since_new_orders": round(age_h, 1)}


def schema_report(ti, dag_run, warehouse: str) -> str:
    """Email the source columns the load added or found missing, if any (airflow_emails.schema_email)."""
    email = airflow_emails.schema_email(
        warehouse=warehouse,
        run_id=dag_run.run_id,
        status=json.loads(ti.xcom_pull(task_ids="dlt_ingest")),
    )
    if email:
        _send(email)
    print(f"email: {email.subject}" if email else "email: none (no source column changes)")
    return email.kind if email else "none"
