"""Checks between an agent's arguments and MetricFlow. No MetricFlow import, so plain pytest covers it.

`mf`'s where parameter is a SQL string: `(select 1) = 1` reaches the warehouse as written.
So the server never takes one. A filter is a dimension, an operator and values, and
where_constraint() writes the string from those, after checking each of them.
"""

import datetime
import decimal
import re
from collections.abc import Collection
from typing import Literal

from pydantic import BaseModel, ConfigDict

from metrics_mcp.schemas import RefusalCode

Value = bool | int | float | str
MAX_ROWS = 500
# A page is read as the first offset + limit + 1 rows of the ordered result (MetricFlow has no offset), so
# the offset is bounded too: far beyond the ~3,000 sellers of the marts.
MAX_OFFSET = 50_000
# Claude Code cuts a tool reply at about 25,000 tokens: a 69,448-character reply never reached the
# agent (#428). Counted on the reply's indented text, the longer of the two forms the SDK sends
# (Claude Code read the compact one, about a quarter shorter), so both stay well below.
MAX_REPLY_CHARS = 50_000
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_NARROW = "Narrow the query: add a filter, group by a coarser dimension or ask for fewer rows (limit with order_by)."
_LIST_OPERATORS = {"in", "not in"}
# Entities whose values are person ids (policy tag person_id, D94). MetricFlow takes an entity
# as a group by, and a group by `customer` would hand `customer_unique_id` values to the agent
# (#281). tests/test_semantic_names.py keeps this in step with the semantic YAML.
PERSON_ENTITIES = frozenset({"customer"})


class Refused(ValueError):
    """A request the server turns down; the tool returns it as a typed Refusal (#364)."""

    def __init__(self, code: RefusalCode, reason: str) -> None:
        super().__init__(reason)
        self.code: RefusalCode = code


class Filter(BaseModel):
    """One condition on a dimension of the queried metrics."""

    model_config = ConfigDict(extra="forbid")

    dimension: str
    operator: Literal["=", "!=", "<", "<=", ">", ">=", "in", "not in"]
    value: Value | list[Value]


def _literal(value: Value) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value)
    if "{" in value or "}" in value:  # the where string goes through Jinja
        raise Refused("invalid_argument", f"Filter value {value!r}: braces are not allowed")
    return "'" + value.replace("'", "''") + "'"


def check_not_person(name: str) -> None:
    """Refuse a person entity, alone or through a join path (`customer`, `order_item__customer`).

    Its dimensions stay open: `customer__state` names the state, not the person.
    """
    entity = name.rsplit("__", 1)[-1]
    if entity in PERSON_ENTITIES:
        raise Refused(
            "person_id",
            f"{name!r} is a person id: the server never returns or filters by one. "
            f"Group by the person's dimensions instead (e.g. {entity}__state), or count people with a metric.",
        )


def where_constraint(condition: Filter, dimensions: Collection[str], time_grains: dict[str, str]) -> str:
    """The where string for one filter; the dimension must belong to the queried metrics."""
    name = condition.dimension
    check_not_person(name)
    if name not in dimensions:
        raise Refused("unknown_dimension", f"Unknown dimension {name!r} for these metrics. Available: {', '.join(sorted(dimensions))}")
    if name in time_grains:
        column = f"{{{{ TimeDimension('{name}', '{time_grains[name]}') }}}}"
    else:
        column = f"{{{{ Dimension('{name}') }}}}"

    if condition.operator in _LIST_OPERATORS:
        if not isinstance(condition.value, list) or not condition.value:
            raise Refused("invalid_argument", f"Operator {condition.operator!r} takes a non-empty list of values")
        return f"{column} {condition.operator} ({', '.join(_literal(v) for v in condition.value)})"
    if isinstance(condition.value, list):
        raise Refused("invalid_argument", f"Operator {condition.operator!r} takes one value")
    return f"{column} {condition.operator} {_literal(condition.value)}"


def check_metrics(requested: list[str], known: Collection[str]) -> None:
    if not requested:
        raise Refused("invalid_argument", "Name at least one metric.")
    unknown = [name for name in requested if name not in known]
    if unknown:
        raise Refused("unknown_metric", f"Unknown metric(s) {unknown}. Available: {', '.join(sorted(known))}")


def check_group_by(names: list[str]) -> None:
    """MetricFlow resolves the names and reports unknown ones; this keeps anything else and person ids out."""
    for name in names:
        if not _NAME.match(name):
            raise Refused("invalid_argument", f"Invalid group by name {name!r}")
        check_not_person(name)


def check_order_by(names: list[str], metrics: list[str], group_by: list[str]) -> None:
    allowed = {*metrics, *group_by}
    for name in names:
        if name.removeprefix("-") not in allowed:
            raise Refused("invalid_argument", f"Order by {name!r}: use a queried metric or group by, '-' for descending")


def check_limit(limit: int) -> None:
    if limit < 1:
        raise Refused("invalid_argument", f"Limit must be between 1 and {MAX_ROWS}")
    if limit > MAX_ROWS:
        raise Refused("too_many_rows", f"Limit {limit} is over the cap of {MAX_ROWS} rows. {_NARROW}")


def check_offset(offset: int) -> None:
    if not 0 <= offset <= MAX_OFFSET:
        raise Refused("invalid_argument", f"Offset must be between 0 and {MAX_OFFSET}")


def stable_order(order_by: list[str], group_by: list[str]) -> list[str]:
    """The caller's order, then every group by not yet in it, so no two rows tie and a page boundary is exact (#446).

    Rows of one result differ in their group by values, so ordering by all of them is a total order:
    the same query gives the same rows in the same places on every call, which paging relies on.
    """
    named = {name.removeprefix("-") for name in order_by}
    return [*order_by, *(name for name in group_by if name not in named)]


def check_reply_size(chars: int) -> None:
    """The row cap does not bound the width of a row, nor a list of dimension values."""
    if chars > MAX_REPLY_CHARS:
        raise Refused("too_many_rows", f"The reply has {chars} characters, over the cap of {MAX_REPLY_CHARS}. {_NARROW}")


def json_value(value: object) -> object:
    """A warehouse value as JSON."""
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, datetime.date):  # datetime included
        return value.isoformat()
    return value
