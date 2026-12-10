"""tsql_parity/test_api_parity.py (#484): an unreachable SQL Server skips locally, fails in CI."""

import pytest

from tsql_parity import mssql, test_api_parity


def _down(_sql: str) -> list:
    raise ConnectionError("login failed")


def test_skips_locally(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.setattr(mssql, "query", _down)
    with pytest.raises(pytest.skip.Exception):
        test_api_parity.require_loaded_sql_server()


@pytest.mark.parametrize("query", [_down, lambda _sql: [(0,)]])
def test_fails_in_ci(monkeypatch: pytest.MonkeyPatch, query: object) -> None:
    monkeypatch.setenv("CI", "true")
    monkeypatch.setattr(mssql, "query", query)
    with pytest.raises(pytest.fail.Exception, match="CI loads SQL Server"):
        test_api_parity.require_loaded_sql_server()
