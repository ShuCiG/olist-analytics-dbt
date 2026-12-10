"""The parity endpoint of the job-control API with the real runner (#380).

`tests/test_api.py` drives `POST /v1/parity/run` with a fake runner. Here the runner is the real one:
the API starts `python -m tsql_parity.run` as a subprocess against the Compose SQL Server and the
Olist CSV dump, and the job's result carries the report. Needs what the rest of this folder needs
(SQL Server, Java) plus `OLIST_CSV_DIR`; without them the test is skipped.

    OLIST_CSV_DIR=<folder> uv run pytest tsql_parity/test_api_parity.py
"""

import asyncio
import json
import os
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from api.app import create_app
from api.clients import Client, Role
from api.settings import Settings
from api.signing import signed_headers
from tsql_parity import mssql

SECRET = b"parity-integration-secret-0123456789-abcdef"
TIMEOUT_SECONDS = 20 * 60

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def csv_dir() -> Path:
    raw = os.environ.get("OLIST_CSV_DIR")
    if not raw:
        pytest.skip("OLIST_CSV_DIR is not set")
    return Path(raw)


def unavailable(reason: str) -> None:
    """Skip locally; fail in CI, where the step before loaded SQL Server: there a missing
    table or a broken helper is a regression, not a missing setup (#484)."""
    if os.environ.get("CI"):
        pytest.fail(f"{reason} (CI loads SQL Server before this test)")
    pytest.skip(reason)


def require_loaded_sql_server() -> None:
    """The job runs with skip_load: the raw tables must be there already (the parity run before this test)."""
    try:
        rows = mssql.query("select count(*) from raw_orders")
    except Exception as error:
        unavailable(f"SQL Server with the loaded tables is not reachable: {error}")
        return
    if not rows or rows[0][0] == 0:
        unavailable("SQL Server tables are empty: run `python -m tsql_parity.run` first")


@asynccontextmanager
async def running(app: FastAPI) -> AsyncGenerator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=transport, base_url="http://api.test") as client:
        yield client


async def call(client: httpx.AsyncClient, method: str, path: str, body: dict[str, Any] | None = None) -> httpx.Response:
    raw = json.dumps(body).encode() if body is not None else b""
    headers = signed_headers(SECRET, "parity-test", method, path, raw, now=time.time())
    if raw:
        headers["Content-Type"] = "application/json"
        headers["Idempotency-Key"] = "parity-integration"
    return await client.request(method, path, content=raw, headers=headers)


async def test_the_parity_endpoint_runs_the_real_parity_job(tmp_path: Path) -> None:
    dump = csv_dir()
    require_loaded_sql_server()
    settings = Settings(
        clients=(Client("parity-test", SECRET, Role.admin),),
        db_path=tmp_path / "jobs.sqlite3",
        olist_csv_dir=dump,
        job_timeout_seconds=TIMEOUT_SECONDS,
        max_attempts=1,
    )
    app = create_app(settings)  # the real SubprocessRunner
    async with running(app) as client:
        started = await call(client, "POST", "/v1/parity/run", {"skip_load": True})
        assert started.status_code == 202
        job_id = started.json()["id"]

        # The same request again is the same job, not a second parity run
        replay = await call(client, "POST", "/v1/parity/run", {"skip_load": True})
        assert replay.json()["id"] == job_id
        assert replay.headers["Idempotent-Replayed"] == "true"

        status = started.json()["status"]
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while status in ("queued", "running") and time.monotonic() < deadline:
            await asyncio.sleep(2)
            status = (await call(client, "GET", f"/v1/jobs/{job_id}")).json()["status"]

        result = (await call(client, "GET", f"/v1/jobs/{job_id}/result")).json()
        assert status == "succeeded", result["output_tail"]
        assert result["exit_code"] == 0
        assert result["artifact"] == "tsql_parity/report.md"
        report = (Path(settings.repo_root) / result["artifact"]).read_text(encoding="utf-8")
        assert "## Faithful port (the CI gate)" in report
        assert "DIFFERENCE" not in report.split("## Naive port")[0]
