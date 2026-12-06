"""The server on built marts, through a real MCP client over stdio.

Needs built marts and a parsed dev manifest, like the dashboard tests: uv run pytest metrics_mcp
"""

import json
import os
import sys
from pathlib import Path
from typing import Any

import anyio
import duckdb
import pytest
from mcp import Client, StdioServerParameters

from metrics_mcp import query, schemas

REPO = Path(__file__).resolve().parents[2]
TOOLS = {"list_metrics", "list_dimensions", "dimension_values", "query_metrics", "explain_change"}


def call_all(calls: list[tuple[str, dict[str, Any]]]) -> tuple[set[str], dict[str, Any], list[Any]]:
    """One server process for all calls: starting one takes about 10 s."""
    parameters = StdioServerParameters(
        command=sys.executable,
        args=["-m", "metrics_mcp.server"],
        cwd=str(REPO),
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
    )

    async def run() -> tuple[set[str], dict[str, Any], list[Any]]:
        async with Client(parameters) as client:
            tools = await client.list_tools()
            results = [await client.call_tool(name, arguments) for name, arguments in calls]
            return {t.name for t in tools.tools}, {t.name: t for t in tools.tools}, results

    return anyio.run(run)


def payload(result: Any) -> Any:
    assert not result.is_error, result.content
    # An answer or a Refusal is a union, so the SDK wraps the structured form in {"result": ...};
    # the text the agent reads is the bare object
    return json.loads(result.content[0].text)


CHANGE = {"before_start": "2017-10-01", "before_end": "2017-10-31", "after_start": "2017-11-01", "after_end": "2017-11-30"}

CALLS: list[tuple[str, dict[str, Any]]] = [
    ("list_metrics", {}),
    ("list_dimensions", {"metrics": ["revenue"]}),
    ("dimension_values", {"metric": "revenue", "dimension": "customer__state"}),
    ("query_metrics", {"metrics": ["orders"]}),
    (
        "query_metrics",
        {
            "metrics": ["revenue"],
            "group_by": ["customer__state"],
            "start_date": "2017-01-01",
            "end_date": "2017-12-31",
            "filters": [{"dimension": "customer__state", "operator": "in", "value": ["SP", "RJ"]}],
            "order_by": ["-revenue"],
            "include_sql": True,
        },
    ),
    ("query_metrics", {"metrics": ["revenue"], "group_by": ["customer__state"], "limit": 2}),
    ("query_metrics", {"metrics": ["profit"]}),
    ("query_metrics", {"metrics": ["revenue"], "group_by": ["seller__state"]}),
    ("query_metrics", {"metrics": ["revenue"], "filters": [{"dimension": "(select 1)", "operator": "=", "value": 1}]}),
    ("query_metrics", {"metrics": ["revenue"], "sql": "select 1"}),
    ("explain_change", {**CHANGE, "metric": "revenue", "dimensions": ["customer__state"], "top": 2}),
    ("explain_change", {**CHANGE, "metric": "late_delivery_rate", "dimensions": ["customer__state"]}),
    ("explain_change", {**CHANGE, "metric": "customers"}),
    ("explain_change", {**CHANGE, "metric": "average_order_value", "dimensions": ["product__category_name"]}),
    ("explain_change", {**CHANGE, "metric": "revenue", "dimensions": ["customer"]}),
    ("explain_change", {**CHANGE, "metric": "revenue", "dimensions": ["product__category_name", "seller", "customer__state"]}),
    ("explain_change", {**CHANGE, "metric": "paid_amount", "dimensions": ["payment__payment_type"]}),
    ("query_metrics", {"metrics": ["item_revenue"], "group_by": ["seller"], "limit": query.MAX_ROWS + 1}),
    # within the row cap, over the size cap: four metrics a row
    (
        "query_metrics",
        {"metrics": ["revenue", "orders", "customers", "average_order_value"], "group_by": ["metric_time__day"], "limit": query.MAX_ROWS},
    ),
    ("query_metrics", {"metrics": ["item_revenue"], "group_by": ["seller"], "limit": query.MAX_ROWS}),
    ("query_metrics", {"metrics": ["item_revenue"], "group_by": ["seller"], "limit": 1, "offset": -1}),
]


@pytest.fixture(scope="module")
def session() -> tuple[set[str], dict[str, Any], list[Any]]:
    return call_all(CALLS)


def test_only_the_five_tools_and_no_sql_argument(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    names, tools, _ = session
    assert names == TOOLS
    arguments = json.dumps([tool.input_schema.get("properties", {}) for tool in tools.values()])
    assert '"sql"' not in arguments
    assert '"where"' not in arguments


def test_catalog(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    metrics, dimensions, values, *_ = session[2]
    assert "revenue" in {m["name"] for m in payload(metrics)["metrics"]}
    assert "customer__state" in {d["name"] for d in payload(dimensions)["dimensions"]}
    assert "SP" in payload(values)["values"]


def test_query_returns_metricflow_rows(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    _, _, results = session
    database = os.environ.get("DBT_DUCKDB_PATH", str(REPO / "data" / "olist.duckdb"))
    with duckdb.connect(database, read_only=True) as connection:
        (orders,) = connection.execute("select count(*) from marts.fct_orders").fetchone() or (None,)
    assert payload(results[3])["rows"] == [{"orders": orders}]
    assert payload(results[3])["columns"] == [{"name": "orders", "role": "metric", "key_format": None}]
    filtered = payload(results[4])
    assert [row["customer__state"] for row in filtered["rows"]] == ["SP", "RJ"]
    assert filtered["truncated"] is False
    assert "fct_orders" in filtered["sql"]
    assert filtered["columns"] == [{"name": "customer__state", "role": "dimension", "key_format": None}, {"name": "revenue", "role": "metric", "key_format": None}]


def test_limit_reports_truncation(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    limited = payload(session[2][5])
    assert len(limited["rows"]) == 2
    assert limited["truncated"] is True


def refusal(result: Any, code: str, message: str) -> None:
    """A typed answer, not a protocol error: the agent reads `code` and `reason`."""
    answer = payload(result)
    assert answer["status"] == "refused"
    assert answer["code"] == code
    assert message in answer["reason"]


@pytest.mark.parametrize(
    ("index", "code", "message"),
    [(6, "unknown_metric", "Unknown metric"), (7, "invalid_query", "seller__state"), (8, "unknown_dimension", "Unknown dimension")],
)
def test_bad_requests_come_back_as_typed_refusals(
    session: tuple[set[str], dict[str, Any], list[Any]], index: int, code: str, message: str
) -> None:
    refusal(session[2][index], code, message)


def test_sql_argument_does_not_reach_the_warehouse(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    # Unknown arguments are ignored or refused, never used: the result is the plain metric
    result = session[2][9]
    assert result.is_error or payload(result)["sql"] is None


def test_explain_change_adds_up_to_the_total(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    revenue = payload(session[2][10])
    assert revenue["delta"] == pytest.approx(revenue["after"] - revenue["before"])
    (by_state,) = revenue["breakdowns"]
    rows = [*by_state["drivers"], *([by_state["other"]] if by_state["other"] else [])]
    assert len(by_state["drivers"]) == 2
    assert sum(row["delta"] for row in rows) == pytest.approx(revenue["delta"])

    rate = payload(session[2][11])
    assert rate["kind"] == "ratio"
    (by_state,) = rate["breakdowns"]
    assert sum(row["mix"] + row["rate"] for row in by_state["drivers"]) + by_state["other"]["delta"] == pytest.approx(rate["delta"])


@pytest.mark.parametrize(
    ("index", "code", "message"),
    [(12, "not_splittable", "cannot be split"), (13, "unknown_dimension", "product__category_name"), (14, "person_id", "is a person id")],
)
def test_explain_change_refuses_what_it_cannot_split(
    session: tuple[set[str], dict[str, Any], list[Any]], index: int, code: str, message: str
) -> None:
    refusal(session[2][index], code, message)


def test_every_reply_passes_its_schema(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    """The same check the evaluation runs on what an agent was sent (#364)."""
    for (tool, _), result in zip(CALLS, session[2], strict=True):
        if result.is_error:  # the unknown `sql` argument is refused by the SDK before the tool runs
            continue
        assert schemas.validate_reply(tool, payload(result)) is None, (tool, payload(result))


def test_explain_change_splits_revenue_by_order_lines_and_payments(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    """Category and seller live on the order lines: the rows come from item_revenue, same total (D113)."""
    revenue = payload(session[2][15])
    by_dimension = {b["dimension"]: b for b in revenue["breakdowns"]}
    assert {d: b["via"] for d, b in by_dimension.items()} == {
        "product__category_name": "item_revenue",
        "seller": "item_revenue",
        "customer__state": None,
    }
    for breakdown in by_dimension.values():
        rows = [*breakdown["drivers"], *([breakdown["other"]] if breakdown["other"] else [])]
        assert sum(row["delta"] for row in rows) == pytest.approx(revenue["delta"])

    paid = payload(session[2][16])
    (by_type,) = paid["breakdowns"]
    assert by_type["drivers"][0]["member"] == "credit_card"
    rows = [*by_type["drivers"], *([by_type["other"]] if by_type["other"] else [])]
    assert sum(row["delta"] for row in rows) == pytest.approx(paid["delta"])


@pytest.mark.parametrize(("index", "message"), [(17, "cap of 500 rows"), (18, "cap of 50000")])
def test_over_a_cap_comes_back_as_too_many_rows(session: tuple[set[str], dict[str, Any], list[Any]], index: int, message: str) -> None:
    refusal(session[2][index], "too_many_rows", message)


def read_all_pages(order_by: list[str], limit: int) -> tuple[list[Any], list[dict[str, Any]]]:
    """Every page of the seller query, one call after the other, the way an agent follows `next_offset`."""
    calls: list[tuple[str, dict[str, Any]]] = []
    # the number of pages is not known before the first reply, so read generously and stop at the last one
    for page in range(8):
        arguments: dict[str, Any] = {"metrics": ["item_revenue"], "group_by": ["seller"], "limit": limit, "offset": page * limit}
        if order_by:
            arguments["order_by"] = order_by
        calls.append(("query_metrics", arguments))
    results = call_all(calls)[2]
    pages = [payload(result) for result in results]
    return results, pages


@pytest.mark.parametrize("order_by", [[], ["-item_revenue"]])
def test_pages_add_up_to_the_unpaged_result(order_by: list[str]) -> None:
    """Over the cap in total, read in pages: no row lost or repeated, ties in the order stay in place (#446)."""
    database = os.environ.get("DBT_DUCKDB_PATH", str(REPO / "data" / "olist.duckdb"))
    with duckdb.connect(database, read_only=True) as connection:
        sold = "order_status not in ('canceled', 'unavailable')"  # the filter of the metric item_revenue
        (sellers,) = connection.execute(f"select count(distinct seller_id) from marts.fct_order_items where {sold}").fetchone() or (0,)
        total = connection.execute(f"select sum(item_amount) from marts.fct_order_items where {sold}").fetchone() or (0,)
    assert sellers > query.MAX_ROWS, "the marts have too few sellers to need a second page"

    limit = query.MAX_ROWS
    results, pages = read_all_pages(order_by, limit)
    rows: list[dict[str, Any]] = []
    for result, page in zip(results, pages, strict=True):
        assert len(result.content[0].text) <= query.MAX_REPLY_CHARS
        assert len(page["rows"]) <= limit
        rows += page["rows"]
        if not page["truncated"]:
            assert page["next_offset"] is None
            break
        assert page["next_offset"] == len(rows)
    else:
        pytest.fail("the last page was not reached")

    keys = [row["seller"] for row in rows]
    assert len(keys) == len(set(keys)) == sellers
    assert sum(row["item_revenue"] for row in rows if row["item_revenue"] is not None) == pytest.approx(float(total[0]), rel=1e-9)

    # same rows, same places, on a second read
    assert [row["seller"] for row in read_all_pages(order_by, limit)[1][0]["rows"]] == keys[:limit]
    if order_by:
        values = [row["item_revenue"] for row in rows]
        assert values == sorted(values, reverse=True)


def test_a_negative_offset_is_refused(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    refusal(session[2][20], "invalid_argument", "Offset must be between")


def test_no_reply_is_over_the_size_cap(session: tuple[set[str], dict[str, Any], list[Any]]) -> None:
    """Measured on the text the agent is sent, the largest query that is still answered included."""
    results = session[2]
    assert len(payload(results[19])["rows"]) == query.MAX_ROWS
    assert max(len(result.content[0].text) for result in results) <= query.MAX_REPLY_CHARS
