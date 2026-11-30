"""JSON logs with structlog. One line per event on stderr (stdout stays free: the last
stdout line of ingestion/pipeline.py is the feed status JSON that Airflow reads).

Every record carries `timestamp`, `level`, `event`, `run_id` (env OLIST_RUN_KEY, else
"local"), `trace_id`, plus the fields of the call: `stage` (bound by `tracing.stage`),
`model`, `layer`, `duration_s`.
"""

from __future__ import annotations

import logging
import os
import sys
from collections.abc import MutableMapping
from typing import Any

import structlog

REQUIRED_FIELDS = ("timestamp", "level", "event", "run_id", "trace_id")


def run_key() -> str:
    return os.environ.get("OLIST_RUN_KEY", "local")


def _add_run(_: Any, __: str, event: MutableMapping[str, Any]) -> MutableMapping[str, Any]:
    from observability.tracing import trace_id_for

    event.setdefault("run_id", run_key())
    event.setdefault("trace_id", trace_id_for(run_key()))
    return event


def _stderr_logger(*_: Any) -> structlog.PrintLogger:
    """sys.stderr looked up per record, not kept at configure() time: a stream that was
    replaced and closed since (pytest's capture) must not break later log calls."""
    return structlog.PrintLogger(file=sys.stderr)


def configure(level: int = logging.INFO) -> None:
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _add_run,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        logger_factory=_stderr_logger,
        cache_logger_on_first_use=False,
    )


def get_logger(name: str = "olist") -> Any:
    return structlog.get_logger(name)
