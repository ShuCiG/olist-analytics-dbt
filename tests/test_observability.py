"""Structured logs and traces (#362): JSON records carry the required fields, one run is
one trace with the four stage spans, dbt results become model spans with layer."""

import json
import re
from pathlib import Path

import pytest

from observability import cli, dbt_trace, logs, tracing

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
