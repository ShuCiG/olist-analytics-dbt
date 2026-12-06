"""MCP server over the MetricFlow semantic layer, on the local DuckDB marts (D104).

An agent picks metrics, dimensions and filters; MetricFlow writes the SQL. No tool takes
SQL, and the connection is read-only (dbt target `mcp`). Run over stdio:

    uv run python -m metrics_mcp.server

Reads transform/target/semantic_manifest.json, so run `dbt parse` on target dev first.
`explain_change` (D110) splits a metric's change between two periods by dimension members;
its maths lives in alerting/metric_drivers.py, shared with the Airflow run email.
"""

import contextlib
import datetime
import functools
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field

from alerting import metric_drivers
from metrics_mcp import query, schemas

if TYPE_CHECKING:
    from metricflow.engine.metricflow_engine import MetricFlowEngine

REPO = Path(__file__).resolve().parents[1]
TRANSFORM = REPO / "transform"
MAX_ERROR_CHARS = 1500
_READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True)

server = MCPServer(
    "olist-metrics",
    instructions=(
        "Governed metrics of the Olist e-commerce marts. Every number comes from a metric defined in "
        "the semantic layer. If no metric or dimension fits a question, say so; there is no way to run SQL."
    ),
)


@functools.cache
def _engine() -> "MetricFlowEngine":
    """Loaded on first use: the imports take about 10 s and would delay the MCP handshake."""
    os.environ["DBT_TARGET"] = "mcp"
    os.environ["DBT_PROJECT_DIR"] = str(TRANSFORM)
    os.environ["DBT_PROFILES_DIR"] = str(TRANSFORM)
    # profiles.yml has a path relative to transform/; a client starts the server from anywhere
    os.environ.setdefault("DBT_DUCKDB_PATH", str(REPO / "data" / "olist.duckdb"))
    with contextlib.redirect_stdout(sys.stderr):  # stdout belongs to the MCP protocol
        from dbt_metricflow.cli.cli_configuration import CLIConfiguration

        configuration = CLIConfiguration()
        configuration.setup(configure_file_logging=False)
        return configuration.mf


def _refusal(error: Exception) -> schemas.Refusal | None:
    """A request turned down for a reason the agent can act on, as a typed answer; None for a real failure."""
    code: schemas.RefusalCode
    if isinstance(error, query.Refused):
        code = error.code
    elif isinstance(error, metric_drivers.NotDecomposable):
        code = "not_splittable"
    elif type(error).__name__ == "InvalidQueryException":  # MetricFlow is imported lazily (about 10 s)
        code = "invalid_query"
    elif isinstance(error, ValueError) and not isinstance(error, json.JSONDecodeError):
        code = "invalid_argument"
    else:
        return None
    return schemas.Refusal(code=code, reason=str(error)[:MAX_ERROR_CHARS])


def _check_size(answer: object) -> None:
    """Refuse an answer too large to reach the agent, measured as the SDK writes its text."""
    if isinstance(answer, BaseModel):
        query.check_reply_size(len(answer.model_dump_json(indent=2)))


def _answering[**P, R](tool: Callable[P, R]) -> Callable[P, R]:
    """Stdout stays with the protocol; a refusal is returned as a `Refusal`, a failure raised as a ToolError.

    The SDK hides the text of any exception other than ToolError, and "unknown metric, these
    exist" is what lets an agent correct itself or refuse. The tool's return annotation is
    `Answer | Refusal`: the SDK validates what comes back against it (#364).
    """

    @functools.wraps(tool)
    def run(*args: P.args, **kwargs: P.kwargs) -> R:
        with contextlib.redirect_stdout(sys.stderr):
            try:
                answer = tool(*args, **kwargs)
                _check_size(answer)
                return answer
            except Exception as error:
                refusal = _refusal(error)
                if refusal is not None:
                    return refusal  # type: ignore[return-value]
                raise ToolError(str(error)[:MAX_ERROR_CHARS]) from error

    return run


def _dimensions(metrics: list[str]) -> list[Any]:
    return list(_engine().list_dimensions(metric_names=metrics))


def _time_grains(dimensions: list[Any]) -> dict[str, str]:
    """Grain of each time dimension, which a filter on it has to name."""
    return {d.dunder_name: d.type_params.time_granularity.value for d in dimensions if d.type.value == "time" and d.type_params}


def _known_metrics() -> set[str]:
    return {metric.name for metric in _engine().list_metrics(include_dimensions=False)}


@server.tool(annotations=_READ_ONLY)
@_answering
def list_metrics() -> schemas.MetricList | schemas.Refusal:
    """All governed metrics: name, type and business definition. Start here."""
    return schemas.MetricList(
        metrics=[
            schemas.MetricInfo(name=m.name, type=m.type.value, description=m.description)
            for m in _engine().list_metrics(include_dimensions=False)
        ]
    )


@server.tool(annotations=_READ_ONLY)
@_answering
def list_dimensions(metrics: list[str]) -> schemas.DimensionList | schemas.Refusal:
    """Dimensions you can group or filter these metrics by; with several metrics, only the shared ones.

    Group time dimensions at any coarser grain with a suffix: metric_time__month, __quarter, __year.
    """
    query.check_metrics(metrics, _known_metrics())
    return schemas.DimensionList(
        dimensions=[
            schemas.DimensionInfo(name=d.dunder_name, type=d.type.value, description=d.description) for d in _dimensions(metrics)
        ]
    )


@server.tool(annotations=_READ_ONLY)
@_answering
def dimension_values(metric: str, dimension: str) -> schemas.DimensionValues | schemas.Refusal:
    """Distinct values of a categorical dimension, for exact filter values (e.g. customer__state = 'SP')."""
    query.check_metrics([metric], _known_metrics())
    dimensions = _dimensions([metric])
    if dimension not in {d.dunder_name for d in dimensions if d.type.value == "categorical"}:
        raise query.Refused("unknown_dimension", f"{dimension!r} is not a categorical dimension of {metric!r}")
    values = _engine().get_dimension_values(metric_names=[metric], get_group_by_values=dimension)
    return schemas.DimensionValues(dimension=dimension, values=[query.json_value(v) for v in values])  # type: ignore[misc]


@server.tool(annotations=_READ_ONLY)
@_answering
def query_metrics(
    metrics: list[str],
    group_by: list[str] | None = None,
    start_date: Annotated[datetime.date | None, Field(description="First day of metric_time, inclusive")] = None,
    end_date: Annotated[datetime.date | None, Field(description="Last day of metric_time, inclusive")] = None,
    filters: list[query.Filter] | None = None,
    order_by: Annotated[list[str] | None, Field(description="Queried metric or group by; prefix '-' for descending")] = None,
    limit: Annotated[int, Field(description=f"Rows to return per page, up to {query.MAX_ROWS}")] = 100,
    offset: Annotated[int, Field(description="Rows to skip, to read the next page: the `next_offset` of the previous reply")] = 0,
    include_sql: bool = False,
) -> schemas.QueryAnswer | schemas.Refusal:
    """Values of metrics, optionally by dimensions, for a period, with filters. MetricFlow writes the SQL.

    Without group_by the result is one row over all the data. Use start_date and end_date for the
    period; use filters for other dimensions. `truncated` tells when more rows exist than were returned;
    then `next_offset` is the `offset` that reads the next page of the same query. Rows come in a fixed
    order (order_by, then the group bys), so pages do not overlap. A page over the row cap or the reply
    size cap is refused (`too_many_rows`): ask for a smaller `limit`, or narrow the query.
    """
    from metricflow.engine.metricflow_engine import MetricFlowQueryRequest

    group_by = group_by or []
    order_by = order_by or []
    query.check_metrics(metrics, _known_metrics())
    query.check_group_by(group_by)
    query.check_order_by(order_by, metrics, group_by)
    query.check_limit(limit)
    query.check_offset(offset)
    where: list[str] = []
    if filters:
        dimensions = _dimensions(metrics)
        names = {d.dunder_name for d in dimensions}
        where = [query.where_constraint(f, names, _time_grains(dimensions)) for f in filters]
    result = _engine().query(
        MetricFlowQueryRequest.create(
            metric_names=metrics,
            group_by_names=group_by or None,
            time_constraint_start=datetime.datetime.combine(start_date, datetime.time.min) if start_date else None,
            time_constraint_end=datetime.datetime.combine(end_date, datetime.time.min) if end_date else None,
            where_constraints=where or None,
            order_by_names=query.stable_order(order_by, group_by) or None,
            limit=offset + limit + 1,  # the skipped rows, the page, and one more: tells whether rows follow
        )
    )
    table = result.result_df
    if table is None:
        raise RuntimeError("MetricFlow returned no result table")
    rows = list(table.rows)[offset:]
    truncated = len(rows) > limit
    return schemas.query_answer(
        metrics,
        group_by,
        [
            {column: query.json_value(value) for column, value in zip(table.column_names, row, strict=True)}
            for row in rows[:limit]
        ],
        truncated=truncated,
        sql=result.sql if include_sql else None,
        next_offset=offset + limit if truncated else None,
    )


@server.tool(annotations=_READ_ONLY)
@_answering
def explain_change(
    metric: str,
    before_start: Annotated[datetime.date, Field(description="First day of the earlier period, inclusive")],
    before_end: Annotated[datetime.date, Field(description="Last day of the earlier period, inclusive")],
    after_start: Annotated[datetime.date, Field(description="First day of the later period, inclusive")],
    after_end: Annotated[datetime.date, Field(description="Last day of the later period, inclusive")],
    dimensions: Annotated[
        list[str] | None,
        Field(
            description=(
                "Categorical dimensions to split the change by, or the entity `seller` / `product` (split by id); "
                "default: the usual ones the metric has"
            )
        ),
    ] = None,
    top: Annotated[int, Field(description="Members to list per dimension; the rest are summed as 'other'")] = metric_drivers.TOP_MEMBERS,
) -> schemas.Explanation | schemas.Refusal:
    """Why a metric changed between two periods: the change split by dimension members, largest first.

    Per dimension the rows (top members plus 'other') add up to the total change. For a ratio
    metric each member also has `mix` (it got bigger or smaller) and `rate` (its own ratio moved).
    Only sums, counts and ratios of those can be split; distinct counts and averages are refused.
    `revenue` also splits by order-line dimensions (product__category_name, seller__state, seller):
    those rows come from `item_revenue`, which has the same total (`via` names it).
    """
    top_limit = 10
    query.check_metrics([metric], _known_metrics())
    for name in dimensions or []:
        query.check_not_person(name)
    for first, last in ((before_start, before_end), (after_start, after_end)):
        if first > last:
            raise query.Refused("invalid_argument", f"Period {first} to {last} ends before it starts")
    if not 1 <= top <= top_limit:
        raise query.Refused("invalid_argument", f"top must be between 1 and {top_limit}")
    manifest = json.loads((TRANSFORM / "target" / "semantic_manifest.json").read_text(encoding="utf-8"))
    specs = metric_drivers.specs_from_manifest(manifest)
    spec = metric_drivers.spec_for(specs, metric)  # refuses what cannot be split, with the reason
    group_bys = metric_drivers.metricflow_group_bys(_engine())
    available = metric_drivers.reachable(spec, group_bys)
    chosen = dimensions or [d for d in metric_drivers.EMAIL_DIMENSIONS if d in available]
    unknown = [d for d in chosen if d not in available]
    if unknown or not chosen:
        raise query.Refused("unknown_dimension", f"Unknown or non-categorical dimension(s) {unknown}. Available: {', '.join(sorted(available))}")
    explanation = metric_drivers.explain(
        metric_drivers.metricflow_runner(_engine()),
        specs,
        metric,
        metric_drivers.Period(before_start, before_end),
        metric_drivers.Period(after_start, after_end),
        chosen,
        top,
        group_bys,
    )
    return schemas.explanation(metric_drivers.to_dict(explanation))


if __name__ == "__main__":
    server.run("stdio")
