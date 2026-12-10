"""Structured logs and traces (#362): JSON records carry the required fields, one run is
one trace with the four stage spans, dbt results become model spans with layer."""

import json
import re
from pathlib import Path

import pytest

from observability import cli, dbt_trace, logs, task_trace, tracing

RUN_RESULTS = {
    "results": [
        {
            "unique_id": "model.olist.stg_orders",
            "status": "success",
            "timing": [
                {"name": "compile", "started_at": "2026-11-30T10:00:00.000000Z", "completed_at": "2026-11-30T10:00:01.000000Z"},
                {"name": "execute", "started_at": "2026-11-30T10:00:01.000000Z", "completed_at": "2026-11-30T10:00:03.500000Z"},
            ],
        },
        {
            "unique_id": "model.olist.fct_orders",
            "status": "success",
            "timing": [{"name": "execute", "started_at": "2026-11-30T10:00:04.000000Z", "completed_at": "2026-11-30T10:00:09.000000Z"}],
        },
        {
            "unique_id": "test.olist.unique_fct_orders_order_id",
            "status": "fail",
            "timing": [{"name": "execute", "started_at": "2026-11-30T10:00:09.000000Z", "completed_at": "2026-11-30T10:00:10.000000Z"}],
        },
    ]
}
MANIFEST = {
    "nodes": {
        "model.olist.stg_orders": {"name": "stg_orders", "resource_type": "model", "original_file_path": "models/staging/olist/stg_orders.sql"},
        "model.olist.fct_orders": {"name": "fct_orders", "resource_type": "model", "original_file_path": "models/marts/fct_orders.sql"},
        "test.olist.unique_fct_orders_order_id": {"name": "unique_fct_orders_order_id", "resource_type": "test", "original_file_path": "models/marts/_marts.yml"},
    }
}


@pytest.fixture
def run_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    trace_file = tmp_path / "trace.jsonl"
    monkeypatch.setenv("OLIST_RUN_KEY", "test-run-1")
    monkeypatch.setenv("OLIST_TRACE_FILE", str(trace_file))
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    return trace_file


def spans_of(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_trace_id_is_derived_from_the_run_key() -> None:
    assert tracing.trace_id_for("a") == tracing.trace_id_for("a")
    assert tracing.trace_id_for("a") != tracing.trace_id_for("b")
    assert re.fullmatch(r"[0-9a-f]{32}", tracing.trace_id_for("a"))
    assert re.fullmatch(r"[0-9a-f]{16}", tracing.root_span_id_for("a"))


def test_logs_are_json_with_required_fields(run_env: Path, capsys: pytest.CaptureFixture[str]) -> None:
    logs.configure()
    with tracing.stage("load"):
        logs.get_logger().info("rows_loaded", model="orders", layer="raw", duration_s=1.5)
    lines = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert [r["event"] for r in lines] == ["stage_started", "rows_loaded", "stage_finished"]
    for record in lines:
        assert set(logs.REQUIRED_FIELDS) <= record.keys()
        assert record["run_id"] == "test-run-1"
        assert record["trace_id"] == tracing.trace_id_for("test-run-1")
        assert record["stage"] == "load"
    assert lines[1]["model"] == "orders" and lines[1]["layer"] == "raw" and lines[1]["duration_s"] == 1.5
    assert "duration_s" in lines[2]


def test_stage_failure_marks_the_span_and_the_log(run_env: Path, capsys: pytest.CaptureFixture[str]) -> None:
    logs.configure()
    with pytest.raises(RuntimeError), tracing.stage("load"):
        raise RuntimeError("feed down")
    assert any(json.loads(line)["event"] == "stage_failed" for line in capsys.readouterr().err.splitlines())
    (span,) = spans_of(run_env)
    assert span["name"] == "load" and span["status"] == "ERROR"


def test_a_run_is_one_trace_with_four_stages(run_env: Path, tmp_path: Path) -> None:
    (tmp_path / "rr.json").write_text(json.dumps(RUN_RESULTS), encoding="utf-8")
    (tmp_path / "m.json").write_text(json.dumps(MANIFEST), encoding="utf-8")
    logs.configure()
    with tracing.stage("load"):
        pass
    assert cli.run_stage("publish", ["python", "-c", "pass"]) == 0
    assert cli.main(["dbt-trace", "--run-results", str(tmp_path / "rr.json"), "--manifest", str(tmp_path / "m.json")]) == 0

    spans = spans_of(run_env)
    assert {s["trace_id"] for s in spans} == {tracing.trace_id_for("test-run-1")}
    by_name = {s["name"]: s for s in spans}
    root = by_name[tracing.ROOT_NAME]
    assert root["span_id"] == tracing.root_span_id_for("test-run-1") and root["parent_id"] is None
    for name in tracing.STAGES:
        assert by_name[name]["parent_id"] == root["span_id"], name
    # model spans sit under their stage, with the layer and the model name
    assert by_name["stg_orders"]["parent_id"] == by_name["transform"]["span_id"]
    assert by_name["stg_orders"]["attributes"]["layer"] == "staging"
    assert by_name["fct_orders"]["attributes"]["layer"] == "marts"
    assert by_name["unique_fct_orders_order_id"]["parent_id"] == by_name["tests"]["span_id"]
    # a failed test marks its span and the stage
    assert by_name["unique_fct_orders_order_id"]["status"] == "ERROR" and by_name["tests"]["status"] == "ERROR"
    assert by_name["transform"]["status"] == "UNSET"
    # timings come from dbt: compile + execute of stg_orders = 3.5 s
    span = by_name["stg_orders"]
    assert (span["end_ns"] - span["start_ns"]) == 3_500_000_000


def test_dbt_node_log_lines_carry_model_layer_duration(run_env: Path, capsys: pytest.CaptureFixture[str]) -> None:
    logs.configure()
    dbt_trace.trace_dbt(tracing.provider(), RUN_RESULTS, MANIFEST)
    records = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    node = next(r for r in records if r.get("model") == "fct_orders")
    assert node["layer"] == "marts" and node["stage"] == "transform" and node["duration_s"] == 5.0
    failed = next(r for r in records if r.get("model") == "unique_fct_orders_order_id")
    assert failed["level"] == "error"


def test_stage_command_keeps_the_exit_code(run_env: Path) -> None:
    assert cli.run_stage("publish", ["python", "-c", "raise SystemExit(3)"]) == 3
    (span,) = spans_of(run_env)
    assert span["status"] == "ERROR" and span["attributes"]["exit_code"] == 3


def test_stale_results_give_only_the_root_span(run_env: Path, tmp_path: Path) -> None:
    results = {**RUN_RESULTS, "metadata": {"generated_at": "2026-11-30T09:00:00.000000Z"}}
    (tmp_path / "rr.json").write_text(json.dumps(results), encoding="utf-8")
    (tmp_path / "m.json").write_text(json.dumps(MANIFEST), encoding="utf-8")
    args = ["dbt-trace", "--run-results", str(tmp_path / "rr.json"), "--manifest", str(tmp_path / "m.json"), "--run-start"]
    assert cli.main([*args, "2026-11-30T10:00:00+00:00"]) == 0
    assert [s["name"] for s in spans_of(run_env)] == [tracing.ROOT_NAME]


def test_missing_results_give_only_the_root_span(run_env: Path, tmp_path: Path) -> None:
    assert cli.main(["dbt-trace", "--run-results", str(tmp_path / "none.json"), "--manifest", str(tmp_path / "none2.json")]) == 0
    assert [s["name"] for s in spans_of(run_env)] == [tracing.ROOT_NAME]


@pytest.mark.parametrize("content", ['{"metadata": {"generated_at": "2026-11-30T10:', '{"metadata": {}}', "[]"])
def test_unreadable_results_keep_the_root_span(run_env: Path, tmp_path: Path, content: str) -> None:
    # Tracing only reports: a broken file must not fail the build, the deploy or the DAG run (#475)
    (tmp_path / "rr.json").write_text(content, encoding="utf-8")
    (tmp_path / "m.json").write_text(json.dumps(MANIFEST), encoding="utf-8")
    args = ["dbt-trace", "--run-results", str(tmp_path / "rr.json"), "--manifest", str(tmp_path / "m.json"), "--run-start"]
    assert cli.main([*args, "2026-11-30T10:00:00+00:00"]) == 0
    assert [s["name"] for s in spans_of(run_env)] == [tracing.ROOT_NAME]


def test_a_tracing_bug_exits_0(run_env: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("exporter bug")

    monkeypatch.setattr(tracing, "emit_root", broken)
    assert cli.main(["dbt-trace", "--run-results", str(tmp_path / "no.json"), "--manifest", str(tmp_path / "no.json")]) == 0


def test_logging_survives_a_replaced_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    """configure() once, stderr swapped and closed afterwards (what pytest's capture does
    between tests): the next record goes to the current stderr, no 'closed file' error."""
    import io
    import sys

    first = io.StringIO()
    monkeypatch.setattr(sys, "stderr", first)
    logs.configure()
    first.close()
    second = io.StringIO()
    monkeypatch.setattr(sys, "stderr", second)
    logs.get_logger().info("after_swap")
    assert json.loads(second.getvalue())["event"] == "after_swap"


def test_image_context_has_every_package_the_dags_run() -> None:
    """The Docker build context is an allowlist (.dockerignore). A package a DAG task starts
    with `-m <package>` that is not on it fails in the image only, with ModuleNotFoundError;
    check_dags.py never imports it (found for observability/ in #362)."""
    root = Path(__file__).resolve().parents[1]
    allowed = {line[1:].strip("/") for line in (root / ".dockerignore").read_text(encoding="utf-8").splitlines() if line.startswith("!")}
    used: set[str] = set()
    for dag in (root / "airflow" / "dags").glob("*.py"):
        used |= set(re.findall(r"-m ([a-z_]+)\.", dag.read_text(encoding="utf-8")))
    assert {"observability", "alerting"} <= used, "the pattern no longer finds the packages: fix the test"
    assert used <= allowed, f"not in the image build context: {sorted(used - allowed)}"


def task(task_id: str, state: str, **stamps: str) -> dict:
    times = {key: f"2026-11-30T10:00:{value}Z" for key, value in stamps.items()}
    return {"task_id": task_id, "state": state, "try_number": 1, "pool": "duckdb", **times}


def test_task_spans_show_pool_and_queue_wait(run_env: Path) -> None:
    tasks = [
        task("dlt_ingest", "success", scheduled_when="00", queued_when="04", start_date="05", end_date="20"),
        task("report", "running", scheduled_when="20", queued_when="20", start_date="21"),
        task("check_deletions", "skipped", end_date="22"),
        task("dbt.x.test", "upstream_failed", end_date="23"),
        task("dbt.y.run", "success", start_date="05", scheduled_when="10", queued_when="12", end_date="18"),
        {"task_id": "not_reached", "state": None, "try_number": 0},
        task("trace_run", "running", start_date="25"),
    ]
    now = dbt_trace.to_ns("2026-11-30T10:00:30Z")
    assert task_trace.trace_tasks(tracing.provider(), tasks, now, skip=("trace_run",)) == 5

    spans = spans_of(run_env)
    by_name = {s["name"]: s for s in spans}
    ingest = by_name["task dlt_ingest"]
    assert ingest["parent_id"] == tracing.root_span_id_for("test-run-1")
    assert ingest["attributes"]["pool_wait_s"] == 4.0 and ingest["attributes"]["queue_wait_s"] == 1.0
    assert ingest["end_ns"] - ingest["start_ns"] == 20_000_000_000
    children = {s["name"]: (s["end_ns"] - s["start_ns"]) / 1e9 for s in spans if s["parent_id"] == ingest["span_id"]}
    assert children == {"pool_wait": 4.0, "queue_wait": 1.0, "run": 15.0}
    sensor = by_name["task dbt.y.run"]
    assert sensor["attributes"]["resumed"] and sensor["end_ns"] - sensor["start_ns"] == 13_000_000_000
    assert {s["name"] for s in spans if s["parent_id"] == sensor["span_id"]} == {"resume_wait", "run"}
    assert by_name["task report"]["end_ns"] == now
    skipped = by_name["task check_deletions"]
    assert skipped["start_ns"] == skipped["end_ns"] and skipped["status"] == "UNSET"
    assert by_name["task dbt.x.test"]["status"] == "ERROR"


def test_task_instances_are_read_page_by_page(monkeypatch: pytest.MonkeyPatch) -> None:
    urls: list[str] = []

    def get_json(url: str, token: str | None = None) -> dict:
        urls.append(url)
        if url.endswith("/auth/token"):
            return {"access_token": "t"}
        assert token == "t"
        offset = int(url.rsplit("offset=", 1)[1])
        return {"total_entries": 150, "task_instances": [{"task_id": str(i)} for i in range(offset, min(offset + 100, 150))]}

    monkeypatch.setattr(task_trace, "_get_json", get_json)
    tasks = task_trace.fetch_task_instances("http://api:8080/", "dag", "manual__2026-11-30T10:00:00+00:00")
    assert len(tasks) == 150 and len(urls) == 3
    assert "/dagRuns/manual__2026-11-30T10%3A00%3A00%2B00%3A00/taskInstances?" in urls[1]


def test_unreachable_api_keeps_the_root_span(run_env: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OLIST_AIRFLOW_API", "http://127.0.0.1:1")
    monkeypatch.setenv("AIRFLOW_DAG_ID", "dag")
    monkeypatch.setenv("AIRFLOW_RUN_ID", "run")
    assert cli.main(["dbt-trace", "--run-results", str(tmp_path / "no.json"), "--manifest", str(tmp_path / "no.json")]) == 0
    assert [s["name"] for s in spans_of(run_env)] == [tracing.ROOT_NAME]
