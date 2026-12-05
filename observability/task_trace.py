"""Spans of the Airflow tasks of one run (#433): where a task waited and where it ran.

Task code can't read the metadata database in Airflow 3, so the times come from the
public REST API (stdlib HTTP, no Airflow imports). One span `task <id>` per task, under
the run's root span, from the first known timestamp to the end of the last try, with
children `pool_wait` (scheduled -> queued: waiting for a pool slot or another
scheduler limit), `queue_wait` (queued -> started: waiting for a worker) and `run`.
A deferred task that resumed (Cosmos' sensors) keeps its first start, while
`scheduled_when` and `queued_when` are those of the last resume: its wait before the
first start is unknown, and the resume's wait is the child `resume_wait` (span
attribute `resumed`).
Earlier tries are not listed by the endpoint: `try_number` says there were some.
"""

from __future__ import annotations

import json
import urllib.parse
import urllib.request
from typing import Any

from opentelemetry.sdk.trace import TracerProvider

from observability import tracing
from observability.dbt_trace import to_ns

PAGE = 100  # the API's default maximum page size
TIMEOUT_S = 30
ERROR_STATES = {"failed", "upstream_failed"}


def _get_json(url: str, token: str | None = None) -> dict[str, Any]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=TIMEOUT_S) as response:
        return json.load(response)


def fetch_task_instances(api: str, dag_id: str, run_id: str) -> list[dict[str, Any]]:
    """All task instances of the run. The token endpoint needs no password: the local
    stack runs with SIMPLE_AUTH_MANAGER_ALL_ADMINS."""
    api = api.rstrip("/")
    token = _get_json(f"{api}/auth/token")["access_token"]
    run = urllib.parse.quote(run_id, safe="")
    url = f"{api}/api/v2/dags/{urllib.parse.quote(dag_id, safe='')}/dagRuns/{run}/taskInstances"
    tasks: list[dict[str, Any]] = []
    while True:
        page = _get_json(f"{url}?limit={PAGE}&offset={len(tasks)}", token)
        tasks += page["task_instances"]
        if not page["task_instances"] or len(tasks) >= page["total_entries"]:
            return tasks


def trace_tasks(prov: TracerProvider, tasks: list[dict[str, Any]], now_ns: int, skip: tuple[str, ...] = ()) -> int:
    """Emits the task spans, returns how many. A task with no timestamp at all (not
    reached yet) has no span; one that never started (skipped) gets a span at its end."""
    count = 0
    for task in tasks:
        if task["task_id"] in skip:
            continue
        stamps = {key: to_ns(task[key]) for key in ("scheduled_when", "queued_when", "start_date", "end_date") if task.get(key)}
        if not stamps:
            continue
        state = str(task.get("state"))
        scheduled, queued, started = (stamps.get(k) for k in ("scheduled_when", "queued_when", "start_date"))
        end = stamps.get("end_date")
        if state == "running" or (end is None and started is not None):
            end = now_ns
        if end is None:
            end = max(stamps.values())
        begin = min([*(v for v in (scheduled, queued, started) if v is not None), end])
        resumed = queued is not None and started is not None and queued > started
        waits = {}
        if scheduled is not None and queued is not None and queued >= scheduled:
            waits["resume_wait" if resumed else "pool_wait"] = (scheduled, queued)
        if queued is not None and started is not None and not resumed:
            waits["queue_wait"] = (queued, started)
        attributes: dict[str, Any] = {
            "task_id": task["task_id"],
            "state": state,
            "try_number": int(task.get("try_number") or 0),
            "pool": str(task.get("pool") or ""),
            "resumed": resumed,
        }
        attributes |= {f"{name}_s": round((b - a) / 1e9, 3) for name, (a, b) in waits.items()}
        span = tracing.emit_span(prov, f"task {task['task_id']}", begin, end, attributes=attributes, error=state in ERROR_STATES)
        for name, (a, b) in waits.items():
            tracing.emit_span(prov, name, a, b, parent=span)
        if started is not None and end >= started:
            tracing.emit_span(prov, "run", started, end, parent=span)
        count += 1
    return count
