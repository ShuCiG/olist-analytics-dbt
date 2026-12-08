"""scale_test/bq_guard.py: the gate must not pass on an empty or unexpected selection (#486)."""

import pytest

from scale_test import bq_guard

ARGS = ["--select", "path:models/staging", "--max-gib", "5"]


def _run(monkeypatch: pytest.MonkeyPatch, queries: dict[str, str], argv: list[str]) -> None:
    monkeypatch.setattr(bq_guard, "compile_nodes", lambda select: queries)
    monkeypatch.setattr(bq_guard, "estimate", lambda q: (dict.fromkeys(q, bq_guard.MIN_BILLED), {}))
    bq_guard.main(argv)


def test_empty_selection_exits_1(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit) as exit_info:
        _run(monkeypatch, {}, ARGS)
    assert exit_info.value.code == 1


def test_unexpected_query_count_exits_1(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit) as exit_info:
        _run(monkeypatch, {"a.sql": "select 1"}, [*ARGS, "--expected-queries", "2"])
    assert exit_info.value.code == 1


def test_expected_count_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    _run(monkeypatch, {"a.sql": "select 1", "b.sql": "select 2"}, [*ARGS, "--expected-queries", "2"])
