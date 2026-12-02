"""The run time trend page (#342) renders from `fct_run_duration_daily`'s columns.

No warehouse: `warehouse.query` is replaced by canned frames, so this runs without
built marts.
"""

import sys
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

DASHBOARD = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DASHBOARD))  # Streamlit-style imports

import warehouse  # noqa: E402

PAGE = DASHBOARD / "views" / "platform.py"


def fake_query(builds: int):
    def query(sql: str) -> pd.DataFrame:
        if "fct_run_duration_daily" in sql:
            assert "run_date >= date '" in sql  # a literal date: runs on DuckDB and BigQuery
            assert warehouse.run_duration_table() in sql
            if not builds:
                return pd.DataFrame({"run_date": [], "runs": [], "avg_run_seconds": [], "max_run_seconds": []})
            return pd.DataFrame({
                "run_date": pd.to_datetime(["2026-12-01", "2026-12-02"]),
                "runs": [builds, builds],
                "avg_run_seconds": [90.0, 150.0],
                "max_run_seconds": [100, 240],
            })
        assert warehouse.costs_table() in sql  # bytes billed per day, BigQuery only
        return pd.DataFrame({"run_date": pd.to_datetime(["2026-12-01"]), "gib": [2.5]})

    return query


def run_page(monkeypatch: pytest.MonkeyPatch, builds: int, backend: str = "duckdb") -> AppTest:
    monkeypatch.setattr(warehouse, "query", fake_query(builds))
    monkeypatch.setattr(warehouse, "BACKEND", backend)
    at = AppTest.from_file(str(PAGE), default_timeout=30)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def test_trend_page_renders(monkeypatch: pytest.MonkeyPatch) -> None:
    at = run_page(monkeypatch, builds=3)
    assert [m.value for m in at.metric] == ["6", "2.5 min", "4.0 min"]
    assert [s.value for s in at.subheader] == ["Mean build time per day", "Longest build per day"]


def test_trend_page_adds_bytes_on_bigquery(monkeypatch: pytest.MonkeyPatch) -> None:
    at = run_page(monkeypatch, builds=3, backend="bigquery")
    assert "BigQuery bytes billed per day" in [s.value for s in at.subheader]


def test_run_duration_mart_comes_from_prod_marts_on_bigquery(monkeypatch: pytest.MonkeyPatch) -> None:
    # The live app reads the Airflow feed (`airflow_marts`), which never gets this mart (#421)
    monkeypatch.setattr(warehouse, "BACKEND", "bigquery")
    monkeypatch.setattr(warehouse, "MARTS_DATASET", "airflow_marts")
    monkeypatch.setattr(warehouse, "COSTS_DATASET", "marts")
    assert warehouse.run_duration_table().endswith(".marts.fct_run_duration_daily`")
    monkeypatch.setattr(warehouse, "BACKEND", "duckdb")
    monkeypatch.setattr(warehouse, "MARTS_DATASET", "marts")
    assert warehouse.run_duration_table() == "marts.fct_run_duration_daily"


def test_trend_page_before_the_first_build(monkeypatch: pytest.MonkeyPatch) -> None:
    at = run_page(monkeypatch, builds=0)
    assert len(at.info) == 1 and not at.metric


def test_trend_page_on_both_backends() -> None:
    app = (DASHBOARD / "app.py").read_text(encoding="utf-8")
    base = app.split("\n]\n", 1)[0]
    assert 'st.Page("views/platform.py"' in base  # not inside the BigQuery-only block
