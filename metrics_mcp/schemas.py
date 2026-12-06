"""What the MCP tools return, as Pydantic models (#364). No MetricFlow import, so plain pytest covers it.

Every answer is an object with a `status`: `ok` for the tool's own model, `refused` for a
Refusal. The SDK validates a tool's return value against its annotation, so a result that does
not fit the schema never reaches the agent, and the evaluation validates the stored replies
against the same models (`validate_reply`).
"""

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

# Why a request was turned down; an agent can branch on it, `reason` is for the person reading
RefusalCode = Literal[
    "unknown_metric",  # no such metric: say so, do not pick a similar one
    "unknown_dimension",  # not a dimension of the metrics asked for
    "person_id",  # a person entity was asked for, never returned (#281)
    "not_splittable",  # explain_change cannot split this metric (distinct counts, averages)
    "invalid_argument",  # an argument is out of range or malformed
    "invalid_query",  # MetricFlow rejected the query
    "too_many_rows",  # over the row or reply size cap: narrow the query (#428)
]


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Refusal(_Model):
    """The request cannot be answered as asked. Not an error of the server: do not retry it unchanged."""

    status: Literal["refused"] = "refused"
    code: RefusalCode
    reason: str


class MetricInfo(_Model):
    name: str
    type: str
    description: str | None


class MetricList(_Model):
    status: Literal["ok"] = "ok"
    metrics: list[MetricInfo]


class DimensionInfo(_Model):
    name: str
    type: str
    description: str | None


class DimensionList(_Model):
    status: Literal["ok"] = "ok"
    dimensions: list[DimensionInfo]


class DimensionValues(_Model):
    status: Literal["ok"] = "ok"
    dimension: str
    values: list[bool | int | float | str | None]


# What to write as an answer key for a member that is not text (#407): an agent given `false` /
# `true` or `1` / `2` tends to invent `not late` or `month 1`, which no gold key matches
BOOLEAN_KEY = "Members are true / false. Use them as the keys of an answer, exactly as written, not a description of them."
NUMBER_KEY = "Members are numbers. Use the bare number as the key (1, not 'month 1'), exactly as written."


class Column(_Model):
    name: str
    role: Literal["metric", "dimension"]
    key_format: Annotated[str | None, Field(description="How to write this column's members as keys of an answer; set for boolean and numeric dimensions")] = None


def key_format(values: list[Any]) -> str | None:
    """The hint for a dimension whose members are booleans (also as 'true' / 'false' text) or numbers."""
    members = [v for v in values if v is not None]
    if not members:
        return None
    if all(isinstance(v, bool) or (isinstance(v, str) and v.lower() in ("true", "false")) for v in members):
        return BOOLEAN_KEY
    if all(isinstance(v, int | float) and not isinstance(v, bool) for v in members):
        return NUMBER_KEY
    return None


class QueryAnswer(_Model):
    status: Literal["ok"] = "ok"
    columns: Annotated[list[Column], Field(description="Keys of every row, with what each one is")]
    rows: list[dict[str, bool | int | float | str | None]]
    truncated: Annotated[bool, Field(description="True when more rows exist after these")]
    next_offset: Annotated[int | None, Field(description="Set when truncated: pass it as `offset` with the same query to read the next page")] = None
    sql: str | None = None


class Driver(_Model):
    member: str
    before: float | None
    after: float | None
    delta: float
    mix: float | None = None
    rate: float | None = None
    share: float | None = None


class Breakdown(_Model):
    dimension: str
    drivers: list[Driver]
    other: Driver | None
    members: int
    explained: float
    via: str | None = None
    key_format: str | None = None


class Explanation(_Model):
    status: Literal["ok"] = "ok"
    metric: str
    kind: str
    before_period: str
    after_period: str
    before: float
    after: float
    delta: float
    relative: float | None
    breakdowns: list[Breakdown]


def query_answer(
    metrics: list[str], group_by: list[str], rows: list[dict[str, Any]], truncated: bool, sql: str | None, next_offset: int | None = None
) -> QueryAnswer:
    """Columns follow the queried names: metrics are named as asked, everything else in a row is a group by."""
    names = list(rows[0]) if rows else [*group_by, *metrics]
    columns = [
        Column(
            name=name,
            role="metric" if name in metrics else "dimension",
            key_format=None if name in metrics else key_format([row[name] for row in rows]),
        )
        for name in names
    ]
    return QueryAnswer(columns=columns, rows=rows, truncated=truncated, next_offset=next_offset, sql=sql)


def explanation(raw: dict[str, Any]) -> Explanation:
    result = Explanation.model_validate(raw)
    for breakdown in result.breakdowns:
        breakdown.key_format = key_format([driver.member for driver in breakdown.drivers])
    return result


# tool name -> the model of its `ok` answer
OK_MODELS: dict[str, type[BaseModel]] = {
    "list_metrics": MetricList,
    "list_dimensions": DimensionList,
    "dimension_values": DimensionValues,
    "query_metrics": QueryAnswer,
    "explain_change": Explanation,
}


def validate_reply(tool: str, reply: Any) -> str | None:
    """None when `reply` is a valid answer of `tool` or a valid Refusal, else why not."""
    if isinstance(reply, dict) and reply.get("status") == "refused":
        model: type[BaseModel] = Refusal
    elif tool in OK_MODELS:
        model = OK_MODELS[tool]
    else:
        return f"unknown tool {tool!r}"
    try:
        model.model_validate(reply)
    except Exception as error:
        return str(error)[:300]
    return None
