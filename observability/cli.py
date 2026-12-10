"""Command line of the observability package.

    python -m observability.cli stage publish -- <command ...>
        runs the command inside a `publish` (or other) stage span; exit code kept.
    python -m observability.cli dbt-trace --run-results R --manifest M [--run-start ISO]
        spans + log lines of a dbt run, then the run's root span. With env
        OLIST_AIRFLOW_API, AIRFLOW_DAG_ID and AIRFLOW_RUN_ID also a span per task.

The run is named by env OLIST_RUN_KEY. Export: OTEL_EXPORTER_OTLP_ENDPOINT (Jaeger),
OLIST_TRACE_FILE (JSON lines).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from observability import dbt_trace, logs, task_trace, tracing


def run_stage(name: str, command: list[str]) -> int:
    logs.configure()
    prov = tracing.provider()
    with tracing.stage(name, prov) as span:
        code = subprocess.run(command, check=False).returncode
        if code:
            from opentelemetry.trace import Status, StatusCode

            span.set_status(Status(StatusCode.ERROR))
            span.set_attribute("exit_code", code)
            logs.get_logger().error("stage_command_failed", stage=name, exit_code=code)
    return code


def is_current(results: dict, run_start: str | None) -> bool:
    """False when the results are older than the run (its dbt step was skipped)."""
    if not run_start:
        return True
    return dbt_trace.to_ns(results["metadata"]["generated_at"]) >= dbt_trace.to_ns(run_start)


def trace_airflow_tasks(prov, skip: tuple[str, ...] = ("trace_run",)) -> int:
    """Task spans (task_trace.py) when the run's env names an Airflow run. A trace with
    no task spans is better than none: an API error is logged, not raised."""
    api, dag_id, run_id = (os.environ.get(k) for k in ("OLIST_AIRFLOW_API", "AIRFLOW_DAG_ID", "AIRFLOW_RUN_ID"))
    if not (api and dag_id and run_id):
        return 0
    try:
        tasks = task_trace.fetch_task_instances(api, dag_id, run_id)
        return task_trace.trace_tasks(prov, tasks, time.time_ns(), skip)
    except (OSError, ValueError, KeyError) as error:
        logs.get_logger().warning("task_trace_failed", error=f"{type(error).__name__}: {error}")
        return 0


def dbt_spans(prov, run_results: Path, manifest: Path, run_start: str | None) -> dict:
    """Spans of the dbt nodes; none when the files are missing, stale or unreadable."""
    log = logs.get_logger()
    if not (run_results.exists() and manifest.exists()):
        return {"stages": {}, "nodes": 0}
    try:
        results = json.loads(run_results.read_text(encoding="utf-8"))
        if not is_current(results, run_start):
            log.info("dbt_results_stale", generated_at=results["metadata"]["generated_at"])
            return {"stages": {}, "nodes": 0}
        return dbt_trace.trace_dbt(prov, results, json.loads(manifest.read_text(encoding="utf-8")))
    except Exception as error:  # a truncated file or a new dbt schema: the root span still goes out
        log.warning("dbt_trace_failed", error=f"{type(error).__name__}: {error}")
        return {"stages": {}, "nodes": 0}


def run_dbt_trace(run_results: Path, manifest: Path, run_start: str | None) -> int:
    """Always exits 0: tracing only reports, so its bug must not fail the CI build (and
    with it the prod deploy) or the Airflow run (`trace_run`, #475). Errors are logged."""
    logs.configure()
    log = logs.get_logger()
    try:
        prov = tracing.provider()
        result = dbt_spans(prov, run_results, manifest, run_start)
        tasks = trace_airflow_tasks(prov)  # before `end`: the root span covers them
        ends = [e for _, e in result["stages"].values()]
        starts = [s for s, _ in result["stages"].values()]
        start = dbt_trace.to_ns(run_start) if run_start else (min(starts) if starts else time.time_ns())
        end = max([*ends, time.time_ns()] if run_start else [start, *ends])
        tracing.emit_root(prov, start, end, attributes={"run_id": logs.run_key()})
        prov.force_flush()
        log.info("run_traced", nodes=result["nodes"], tasks=tasks, trace_id=tracing.trace_id_for(logs.run_key()))
    except Exception as error:
        log.warning("run_trace_failed", error=f"{type(error).__name__}: {error}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    stage = sub.add_parser("stage")
    stage.add_argument("name", choices=tracing.STAGES)
    stage.add_argument("cmd", nargs=argparse.REMAINDER)
    dbt = sub.add_parser("dbt-trace")
    dbt.add_argument("--run-results", type=Path, required=True)
    dbt.add_argument("--manifest", type=Path, required=True)
    dbt.add_argument("--run-start")
    args = parser.parse_args(argv)
    if args.command == "stage":
        cmd = args.cmd[1:] if args.cmd[:1] == ["--"] else args.cmd
        if not cmd:
            parser.error("stage needs a command after --")
        return run_stage(args.name, cmd)
    return run_dbt_trace(args.run_results, args.manifest, args.run_start)


if __name__ == "__main__":
    sys.exit(main())
