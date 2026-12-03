"""The MCP tools' response schemas and the check the evaluation runs on replies (#364)."""

from typing import Any

import pytest

from metrics_mcp import query, schemas

OK: dict[str, dict[str, Any]] = {
    "list_metrics": {"status": "ok", "metrics": [{"name": "revenue", "type": "simple", "description": None}]},
    "list_dimensions": {"status": "ok", "dimensions": [{"name": "customer__state", "type": "categorical", "description": "x"}]},
    "dimension_values": {"status": "ok", "dimension": "customer__state", "values": ["SP", None, 3, True]},
    "query_metrics": {
        "status": "ok",
        "columns": [{"name": "revenue", "role": "metric"}],
        "rows": [{"revenue": 1.5}],
        "truncated": False,
        "sql": None,
    },
    "explain_change": {
        "status": "ok",
        "metric": "revenue",
        "kind": "additive",
        "before_period": "2017-10",
        "after_period": "2017-11",
        "before": 1.0,
        "after": 3.0,
        "delta": 2.0,
        "relative": 2.0,
        "breakdowns": [
            {
                "dimension": "customer__state",
                "drivers": [{"member": "SP", "before": 1.0, "after": 3.0, "delta": 2.0}],
                "other": None,
                "members": 1,
                "explained": 1.0,
            }
        ],
    },
}


@pytest.mark.parametrize("tool", sorted(OK))
def test_a_well_formed_answer_passes(tool: str) -> None:
    assert schemas.validate_reply(tool, OK[tool]) is None


@pytest.mark.parametrize("tool", sorted(OK))
def test_every_tool_can_refuse(tool: str) -> None:
    assert schemas.validate_reply(tool, {"status": "refused", "code": "unknown_metric", "reason": "no such metric"}) is None


def test_every_tool_has_a_schema() -> None:
    assert set(OK) == set(schemas.OK_MODELS)


@pytest.mark.parametrize(
    "reply",
    [
        {"status": "ok", "rows": [{"revenue": 1.5}], "truncated": False},  # no columns
        {"status": "ok", "columns": [], "rows": [], "truncated": False, "revenue": 1.5},  # a key of the agent's choosing
        {"status": "ok", "columns": [{"name": "x", "role": "other"}], "rows": [], "truncated": False},
        {"status": "refused", "code": "because", "reason": "x"},  # a code outside the list
        {"status": "refused", "code": "unknown_metric"},  # no reason
        {"rows": [], "truncated": False},  # no status
        "revenue is 5",
    ],
)
def test_a_malformed_reply_fails(reply: object) -> None:
    assert schemas.validate_reply("query_metrics", reply) is not None


def test_unknown_tool_fails() -> None:
    assert schemas.validate_reply("run_sql", {"status": "ok"}) is not None


def test_columns_tell_metrics_from_group_bys() -> None:
    answer = schemas.query_answer(["revenue"], ["customer__state"], [{"customer__state": "SP", "revenue": 2.0}], False, None)
    assert [(c.name, c.role) for c in answer.columns] == [("customer__state", "dimension"), ("revenue", "metric")]
    empty = schemas.query_answer(["revenue"], ["customer__state"], [], False, None)
    assert [c.name for c in empty.columns] == ["customer__state", "revenue"]


def test_checks_raise_typed_refusals() -> None:
    with pytest.raises(query.Refused) as unknown:
        query.check_metrics(["profit"], {"revenue"})
    assert unknown.value.code == "unknown_metric"
    with pytest.raises(query.Refused) as person:
        query.check_not_person("customer")
    assert person.value.code == "person_id"
    with pytest.raises(query.Refused) as limit:
        query.check_limit(0)
    assert limit.value.code == "invalid_argument"


def test_key_format_for_boolean_and_numeric_members() -> None:
    boolean = schemas.query_answer(["m"], ["order__late"], [{"order__late": False, "m": 1.0}, {"order__late": True, "m": 2.0}], False, None)
    assert [c.key_format for c in boolean.columns] == [schemas.BOOLEAN_KEY, None]
    number = schemas.query_answer(["m"], ["cohort__months"], [{"cohort__months": 1, "m": 0.1}], False, None)
    assert number.columns[0].key_format == schemas.NUMBER_KEY
    text = schemas.query_answer(["m"], ["customer__state"], [{"customer__state": "SP", "m": 0.1}], False, None)
    assert text.columns[0].key_format is None
    assert schemas.key_format(["true", "false"]) == schemas.BOOLEAN_KEY
    assert schemas.key_format([None]) is None


def test_caps_refuse_with_the_cap_and_how_to_narrow() -> None:
    query.check_limit(query.MAX_ROWS)
    query.check_reply_size(query.MAX_REPLY_CHARS)
    for check, value, cap in (
        (query.check_limit, query.MAX_ROWS + 1, query.MAX_ROWS),
        (query.check_reply_size, query.MAX_REPLY_CHARS + 1, query.MAX_REPLY_CHARS),
    ):
        with pytest.raises(query.Refused) as refused:
            check(value)
        assert refused.value.code == "too_many_rows"
        assert str(cap) in str(refused.value)
        assert "Narrow the query" in str(refused.value)
        reply = {"status": "refused", "code": refused.value.code, "reason": str(refused.value)}
        assert schemas.validate_reply("query_metrics", reply) is None
