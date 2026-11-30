"""OpenTelemetry spans around the pipeline stages: load, transform, tests, publish.

One pipeline run = one trace. The trace id is derived from the run key (Airflow:
`<dag_id>__<run_id>`, CI: `ci-<run id>`), so every process of a run (dlt task, dbt
results, publish step) joins the same trace without passing the id around. The root
span id is derived the same way; the root span is written last (`emit_root`).

Exporters, both optional (neither = spans are measured, nothing is sent):
- OTLP over HTTP when OTEL_EXPORTER_OTLP_ENDPOINT is set (Jaeger in the Airflow stack);
- a JSON lines file when OLIST_TRACE_FILE is set (CI: becomes part of /status/).
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import time
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator
from opentelemetry.trace import NonRecordingSpan, SpanContext, Status, StatusCode, TraceFlags

STAGES = ("load", "transform", "tests", "publish")
ROOT_NAME = "pipeline_run"


def _digest(text: str, nbytes: int) -> int:
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:nbytes], "big") or 1


def trace_id_for(key: str) -> str:
    return f"{_digest(key, 16):032x}"


def root_span_id_for(key: str) -> str:
    return f"{_digest('root:' + key, 8):016x}"


class RunIdGenerator(RandomIdGenerator):
    """Random span ids, except: the trace id of a new trace and the id of the root span
    are the ones derived from the run key."""

    def __init__(self, key: str) -> None:
        self.key = key
        self.next_span_id: int | None = None

    def generate_trace_id(self) -> int:
        return int(trace_id_for(self.key), 16)

    def generate_span_id(self) -> int:
        if self.next_span_id is not None:
            value, self.next_span_id = self.next_span_id, None
            return value
        return super().generate_span_id()


class JsonLinesExporter(SpanExporter):
    """One span per line: name, ids, start/end (ns), attributes, status."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        with self.path.open("a", encoding="utf-8", newline="\n") as handle:
            for span in spans:
                handle.write(json.dumps(span_record(span)) + "\n")
        return SpanExportResult.SUCCESS


def span_record(span: ReadableSpan) -> dict[str, Any]:
    ctx = span.get_span_context()
    assert ctx is not None
    return {
        "name": span.name,
        "trace_id": f"{ctx.trace_id:032x}",
        "span_id": f"{ctx.span_id:016x}",
        "parent_id": f"{span.parent.span_id:016x}" if span.parent else None,
        "start_ns": span.start_time,
        "end_ns": span.end_time,
        "attributes": dict(span.attributes or {}),
        "status": span.status.status_code.name,
    }


def provider(key: str | None = None, service: str = "olist-pipeline", env: dict[str, str] | None = None) -> TracerProvider:
    from observability.logs import run_key

    env = dict(os.environ) if env is None else env
    prov = TracerProvider(
        resource=Resource.create({"service.name": service}),
        id_generator=RunIdGenerator(key or env.get("OLIST_RUN_KEY") or run_key()),
    )
    if env.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        prov.add_span_processor(SimpleSpanProcessor(OTLPSpanExporter()))
    if env.get("OLIST_TRACE_FILE"):
        prov.add_span_processor(SimpleSpanProcessor(JsonLinesExporter(Path(env["OLIST_TRACE_FILE"]))))
    return prov


def root_context(key: str) -> Context:
    """Parent context: the run's root span (written later, by `emit_root`)."""
    ctx = SpanContext(
        trace_id=int(trace_id_for(key), 16),
        span_id=int(root_span_id_for(key), 16),
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    return trace.set_span_in_context(NonRecordingSpan(ctx))


@contextlib.contextmanager
def stage(name: str, prov: TracerProvider | None = None, **attributes: Any) -> Iterator[Any]:
    """Span `name` under the run's root span, plus `stage_started` / `stage_finished`
    log lines. An exception marks the span as an error and propagates."""
    import structlog

    from observability import logs

    prov = prov or provider()
    key = prov.id_generator.key if isinstance(prov.id_generator, RunIdGenerator) else logs.run_key()
    log = logs.get_logger()
    structlog.contextvars.bind_contextvars(stage=name)
    started = time.monotonic()
    log.info("stage_started")
    try:
        with prov.get_tracer("olist").start_as_current_span(name, context=root_context(key), attributes=attributes) as span:
            yield span
    except BaseException:
        log.error("stage_failed", duration_s=round(time.monotonic() - started, 3))
        raise
    else:
        log.info("stage_finished", duration_s=round(time.monotonic() - started, 3))
    finally:
        structlog.contextvars.unbind_contextvars("stage")
        prov.force_flush()


def emit_span(
    prov: TracerProvider,
    name: str,
    start_ns: int,
    end_ns: int,
    *,
    parent: Any | None = None,
    attributes: dict[str, Any] | None = None,
    error: bool = False,
) -> Any:
    """A span whose times are known after the fact (dbt results). `parent`: a span
    returned by an earlier call; none = under the run's root span."""
    key = prov.id_generator.key if isinstance(prov.id_generator, RunIdGenerator) else "local"
    ctx = trace.set_span_in_context(parent) if parent is not None else root_context(key)
    span = prov.get_tracer("olist").start_span(name, context=ctx, start_time=start_ns, attributes=attributes)
    if error:
        span.set_status(Status(StatusCode.ERROR))
    span.end(end_time=end_ns)
    return span


def emit_root(prov: TracerProvider, start_ns: int, end_ns: int, attributes: dict[str, Any] | None = None, error: bool = False) -> Any:
    """The run's root span, with the derived trace and span ids."""
    gen = prov.id_generator
    assert isinstance(gen, RunIdGenerator)
    gen.next_span_id = int(root_span_id_for(gen.key), 16)
    span = prov.get_tracer("olist").start_span(ROOT_NAME, context=Context(), start_time=start_ns, attributes=attributes)
    if error:
        span.set_status(Status(StatusCode.ERROR))
    span.end(end_time=end_ns)
    return span
