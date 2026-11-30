"""Spans and log lines from a dbt run: `target/run_results.json` + `manifest.json`.

dbt does not trace itself, but every node result carries its start and end time, so the
trace is built after the run: stage spans `transform` (models, seeds, snapshots) and
`tests` (each covers the first start to the last end of its nodes; in `dbt build` they
interleave), a span per node under its stage with `model`, `layer`, `status`, plus one
log line per node (same fields, `duration_s`). Failed and errored nodes mark the span
as an error, and the span id is kept so a status page can point at it.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from opentelemetry.sdk.trace import TracerProvider

from observability import logs, tracing

TEST_TYPES = {"test", "unit_test"}
LAYERS = ("staging", "intermediate", "marts")
ERROR_STATUSES = {"error", "fail", "runtime error"}


def to_ns(stamp: str) -> int:
    return int(datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp() * 1_000_000_000)


def node_window(result: dict[str, Any]) -> tuple[int, int] | None:
    """First start and last end over the node's timing entries (compile, execute)."""
    timing = result.get("timing") or []
    if not timing:
        return None
    return min(to_ns(t["started_at"]) for t in timing), max(to_ns(t["completed_at"]) for t in timing)


def layer_of(node: dict[str, Any]) -> str:
    """staging / intermediate / marts from the model's path, else the resource type."""
    parts = str(node.get("original_file_path", "")).replace("\\", "/").split("/")
    for part in parts:
        if part in LAYERS:
            return part
    return str(node.get("resource_type", "unknown"))


def node_name(unique_id: str, node: dict[str, Any]) -> str:
    return str(node.get("name") or unique_id.rsplit(".", 1)[-1])


def trace_dbt(
    prov: TracerProvider, run_results: dict[str, Any], manifest: dict[str, Any]
) -> dict[str, Any]:
    """Emits stage and node spans. Returns {"stages": {name: (start_ns, end_ns)},
    "spans": {unique_id: span_id}, "nodes": n}."""
    log = logs.get_logger()
    nodes = {**manifest.get("nodes", {}), **manifest.get("unit_tests", {})}
    groups: dict[str, list[tuple[str, dict[str, Any], int, int]]] = {"transform": [], "tests": []}
    for result in run_results.get("results", []):
        window = node_window(result)
        if window is None:
            continue
        unique_id = result["unique_id"]
        node = nodes.get(unique_id, {})
        is_test = node.get("resource_type", unique_id.split(".")[0]) in TEST_TYPES
        groups["tests" if is_test else "transform"].append((unique_id, {**node, **result}, *window))

    stages: dict[str, tuple[int, int]] = {}
    span_ids: dict[str, str] = {}
    for stage_name, items in groups.items():
        if not items:
            continue
        start, end = min(i[2] for i in items), max(i[3] for i in items)
        failed = any(str(i[1].get("status")) in ERROR_STATUSES for i in items)
        stage_span = tracing.emit_span(prov, stage_name, start, end, attributes={"nodes": len(items)}, error=failed)
        stages[stage_name] = (start, end)
        for unique_id, data, n_start, n_end in items:
            status = str(data.get("status"))
            name = node_name(unique_id, data)
            layer = layer_of(data)
            span = tracing.emit_span(
                prov,
                name,
                n_start,
                n_end,
                parent=stage_span,
                attributes={"model": name, "layer": layer, "status": status, "unique_id": unique_id},
                error=status in ERROR_STATUSES,
            )
            span_ids[unique_id] = f"{span.get_span_context().span_id:016x}"
            level = "error" if status in ERROR_STATUSES else "warning" if status == "warn" else "info"
            getattr(log, level)(
                "dbt_node",
                stage=stage_name,
                model=name,
                layer=layer,
                status=status,
                duration_s=round((n_end - n_start) / 1e9, 3),
                span_id=span_ids[unique_id],
            )
    return {"stages": stages, "spans": span_ids, "nodes": sum(len(v) for v in groups.values())}
