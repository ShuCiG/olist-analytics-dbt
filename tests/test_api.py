"""Job-control service (api/): signing, idempotency, state machine, problem+json, OpenAPI check.

The app runs in process behind httpx's ASGI transport; a fake runner records what would start,
so no pipeline or dbt process runs here (one test drives the real runner with a stub command).
"""

import asyncio
import json
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import psutil
import pytest
from fastapi import FastAPI

from api import check_openapi, openapi
from api import runner as runner_module
from api.app import create_app
from api.clients import Client, Role, parse_clients
from api.models import JobKind, JobStatus
from api.runner import Runner, SubprocessRunner
from api.settings import Settings
from api.signing import (
    CLIENT_HEADER,
    NONCE_HEADER,
    SIGNATURE_HEADER,
    TIMESTAMP_HEADER,
    SignatureError,
    signed_headers,
    verify,
)
from api.store import IllegalTransition, JobStore

SECRET = b"unit-test-secret-unit-test-secret-0123456789"
SECRETS = {
    "ops": SECRET,
    "ops2": b"second-operator-secret-0123456789-abcdefgh",
    "reader": b"viewer-secret-viewer-secret-0123456789-abcd",
    "root": b"admin-secret-admin-secret-0123456789-abcdefg",
}
ROLES = {"ops": Role.operator, "ops2": Role.operator, "reader": Role.viewer, "root": Role.admin}
CLIENTS = tuple(Client(name, SECRETS[name], ROLES[name]) for name in SECRETS)
NOW = 1_800_000_000.0


class FakeRunner:
    def __init__(self) -> None:
        self.submitted: list[str] = []
        self.cancelled: list[str] = []

    def submit(self, job_id: str) -> None:
        self.submitted.append(job_id)

    def cancel(self, job_id: str) -> None:
        self.cancelled.append(job_id)

    def shutdown(self) -> None:
        pass


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> float:
        return self.now


class Api:
    """The app plus a client that signs like a real caller."""

    def __init__(self, tmp_path: Path, runner: Runner | None = None, **settings: Any) -> None:
        self.settings = Settings(clients=CLIENTS, db_path=tmp_path / "jobs.sqlite3", **settings)
        self.clock = Clock()
        self.runner = FakeRunner()
        self.app: FastAPI = create_app(self.settings, runner=runner or self.runner, clock=self.clock)
        self.store: JobStore = self.app.state.store
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://api.test")

    async def call(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        key: str | None = None,
        headers: dict[str, str] | None = None,
        secret: bytes | None = None,
        at: float | None = None,
        nonce: str | None = None,
        client: str = "ops",
    ) -> httpx.Response:
        raw = json.dumps(body).encode() if body is not None else b""
        sent = signed_headers(
            secret or SECRETS[client], client, method, path, raw, now=self.clock.now if at is None else at, nonce=nonce
        )
        if raw:
            sent["Content-Type"] = "application/json"
        if key:
            sent["Idempotency-Key"] = key
        sent.update(headers or {})
        return await self.client.request(method, path, content=raw, headers=sent)

    async def start(
        self, key: str = "key-1", body: dict[str, Any] | None = None, client: str = "ops"
    ) -> httpx.Response:
        return await self.call("POST", "/v1/jobs", body or {"kind": "pipeline"}, key=key, client=client)


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def api(tmp_path: Path) -> Iterator[Api]:
    yield Api(tmp_path)


pytestmark = pytest.mark.anyio


async def test_start_job_answers_202_and_hands_it_to_the_runner(api: Api):
    response = await api.start(body={"kind": "dbt_build", "select": "marts"})
    assert response.status_code == 202
    job = response.json()
    assert (job["kind"], job["status"], job["attempts"]) == ("dbt_build", "queued", 0)
    assert job["params"] == {"select": "marts"}
    assert api.runner.submitted == [job["id"]]


async def test_same_key_same_body_returns_the_same_job(api: Api):
    first = await api.start(body={"kind": "pipeline", "until": "2017-03"})
    # Another key order and whitespace are the same request
    second = await api.call("POST", "/v1/jobs", {"until": "2017-03", "kind": "pipeline"}, key="key-1")
    assert second.status_code == 202
    assert second.json()["id"] == first.json()["id"]
    assert second.headers["Idempotent-Replayed"] == "true"
    assert "Idempotent-Replayed" not in first.headers
    assert api.runner.submitted == [first.json()["id"]]


async def test_same_key_other_body_is_409(api: Api):
    await api.start(body={"kind": "pipeline"})
    response = await api.start(body={"kind": "dbt_build"})
    assert response.status_code == 409
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["type"] == "urn:olist-api:problem:idempotency-key-reused"
    assert len(api.runner.submitted) == 1


async def test_same_key_on_another_endpoint_is_409(api: Api):
    api_with_csv = Api(api.settings.db_path.parent / "other", olist_csv_dir=Path("."))
    await api_with_csv.start(key="shared", body={"kind": "pipeline"})
    response = await api_with_csv.call("POST", "/v1/parity/run", {}, key="shared")
    assert response.status_code == 409


async def test_two_requests_at_once_with_one_key_make_one_job(api: Api):
    responses = await asyncio.gather(*(api.start(key="race") for _ in range(8)))
    assert {r.status_code for r in responses} == {202}
    assert len({r.json()["id"] for r in responses}) == 1
    assert len(api.runner.submitted) == 1
    assert sum("Idempotent-Replayed" not in r.headers for r in responses) == 1


async def test_two_requests_at_once_with_one_key_and_different_bodies_make_one_job(api: Api):
    bodies = [{"kind": "pipeline", "until": f"2017-0{n}"} for n in range(1, 5)]
    responses = await asyncio.gather(*(api.start(key="race", body=b) for b in bodies))
    assert sorted(r.status_code for r in responses) == [202, 409, 409, 409]
    assert len(api.runner.submitted) == 1


@pytest.mark.parametrize("digits", [13, 400, 5000])
async def test_oversized_timestamp_is_401_not_500(api: Api, digits: int):
    response = await api.call("GET", "/v1/jobs/x", headers={"X-Timestamp": "9" * digits})
    assert response.status_code == 401
    assert response.json()["type"] == "urn:olist-api:problem:bad-timestamp"


async def test_expired_timestamp_is_401(api: Api):
    response = await api.call("GET", "/v1/jobs/x", at=NOW - 301)
    assert response.status_code == 401
    assert response.json()["type"] == "urn:olist-api:problem:stale-timestamp"
    assert response.headers["www-authenticate"] == "HMAC"
    assert (await api.call("GET", "/v1/jobs/x", at=NOW + 301)).status_code == 401
    # Inside the window the request gets as far as the lookup
    assert (await api.call("GET", "/v1/jobs/x", at=NOW - 299)).status_code == 404


async def test_forged_signature_is_401(api: Api):
    wrong_secret = await api.call("GET", "/v1/jobs/x", secret=b"not-the-secret-not-the-secret-not-the-secret")
    assert wrong_secret.json()["type"].endswith("bad-signature")
    # Signed for one body, sent with another
    headers = signed_headers(SECRET, "ops", "POST", "/v1/jobs", b'{"kind": "pipeline"}', now=NOW)
    tampered = await api.client.post(
        "/v1/jobs", content=b'{"kind": "dbt_build"}', headers={**headers, "Idempotency-Key": "k"}
    )
    assert tampered.status_code == 401
    # Signed for one path, sent to another
    headers = signed_headers(SECRET, "ops", "GET", "/healthz", b"", now=NOW)
    assert (await api.client.get("/v1/jobs/x", headers=headers)).status_code == 401
    # Right length, not hex
    garbage = await api.call("GET", "/v1/jobs/x", headers={SIGNATURE_HEADER: "Z" * 64})
    assert garbage.json()["type"].endswith("bad-signature")
    assert api.store.ping() is None
    assert api.runner.submitted == []


async def test_missing_signature_headers_are_401_not_422(api: Api):
    response = await api.client.post("/v1/jobs", json={"kind": "pipeline"})
    assert response.status_code == 401
    assert response.json()["type"].endswith("missing-signature")


async def test_a_nonce_works_once(api: Api):
    nonce = "a-fixed-nonce-0123456789"
    assert (await api.call("GET", "/v1/jobs/x", nonce=nonce)).status_code == 404
    again = await api.call("GET", "/v1/jobs/x", nonce=nonce)
    assert again.status_code == 401
    assert again.json()["type"].endswith("replayed-nonce")


async def test_an_unsigned_caller_cannot_burn_nonces(api: Api):
    nonce = "a-fixed-nonce-0123456789"
    forged = await api.call("GET", "/v1/jobs/x", nonce=nonce, secret=b"x" * 40)
    assert forged.status_code == 401
    assert (await api.call("GET", "/v1/jobs/x", nonce=nonce)).status_code == 404


async def test_old_nonces_are_forgotten(api: Api):
    assert api.store.use_nonce("n" * 20, now=NOW, window_seconds=300)
    assert not api.store.use_nonce("n" * 20, now=NOW + 599, window_seconds=300)
    assert api.store.use_nonce("n" * 20, now=NOW + 601, window_seconds=300)


async def test_probes_need_no_signature(api: Api):
    assert (await api.client.get("/healthz")).json() == {"status": "ok"}
    assert (await api.client.get("/readyz")).json() == {"status": "ok"}


async def test_errors_are_problem_json(api: Api):
    missing = await api.call("GET", "/v1/jobs/nope")
    assert missing.status_code == 404
    assert missing.headers["content-type"] == "application/problem+json"
    assert set(missing.json()) == {"type", "title", "status", "detail", "instance"}
    assert missing.json()["instance"] == "/v1/jobs/nope"

    invalid = await api.start(body={"kind": "pipeline", "select": "marts"})
    assert invalid.status_code == 422
    assert invalid.headers["content-type"] == "application/problem+json"
    assert invalid.json()["errors"][0]["message"].startswith("Value error")

    no_key = await api.call("POST", "/v1/jobs", {"kind": "pipeline"})
    assert no_key.status_code == 422
    assert no_key.json()["errors"][0]["where"] == "header.Idempotency-Key"

    assert (await api.start(body={"kind": "pipeline", "select": "--profiles-dir"})).status_code == 422
    assert (await api.start(body={"kind": "dbt_build", "select": "--vars"})).status_code == 422
    assert (await api.start(body={"kind": "pipeline", "until": "2017-13"})).status_code == 422
    assert (await api.start(body={"kind": "pipeline", "target": "prod"})).status_code == 422
    assert (await api.call("DELETE", "/v1/jobs/x")).headers["content-type"] == "application/problem+json"


async def test_parity_needs_the_dump_folder(api: Api):
    response = await api.call("POST", "/v1/parity/run", {}, key="p1")
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/problem+json"

    with_csv = Api(api.settings.db_path.parent / "csv", olist_csv_dir=Path("dump"))
    started = await with_csv.call("POST", "/v1/parity/run", {"skip_load": True}, key="p1")
    assert started.status_code == 202
    assert (started.json()["kind"], started.json()["params"]) == ("parity", {"skip_load": True})


async def test_status_and_result_follow_the_job(api: Api):
    job_id = (await api.start()).json()["id"]
    assert (await api.call("GET", f"/v1/jobs/{job_id}")).json()["status"] == "queued"
    assert (await api.call("GET", f"/v1/jobs/{job_id}/result")).status_code == 409

    api.clock.now += 10
    api.store.transition(job_id, JobStatus.running, now=api.clock.now)
    running = (await api.call("GET", f"/v1/jobs/{job_id}")).json()
    assert (running["status"], running["attempts"]) == ("running", 1)
    assert running["started_at"].startswith("2027-01-15T08:00:10")
    assert running["finished_at"] is None

    api.clock.now += 5
    result = {"exit_code": 0, "summary": "ok", "output_tail": "done", "artifact": "transform/target/run_results.json"}
    api.store.transition(job_id, JobStatus.succeeded, now=api.clock.now, result=result)
    done = (await api.call("GET", f"/v1/jobs/{job_id}")).json()
    assert (done["status"], done["finished_at"].startswith("2027-01-15T08:00:15")) == ("succeeded", True)
    assert (await api.call("GET", f"/v1/jobs/{job_id}/result")).json() == {"job_id": job_id, "status": "succeeded", **result}


@pytest.mark.parametrize(
    ("path", "new"),
    [
        ([], JobStatus.succeeded),  # queued -> succeeded: never ran
        ([], JobStatus.failed),
        ([JobStatus.running, JobStatus.succeeded], JobStatus.running),  # a finished job does not restart
        ([JobStatus.running, JobStatus.succeeded], JobStatus.queued),
        ([JobStatus.running, JobStatus.failed], JobStatus.queued),
        ([JobStatus.running, JobStatus.failed], JobStatus.succeeded),
        ([JobStatus.running], JobStatus.running),
        ([JobStatus.cancelled], JobStatus.running),  # cancelled is final too
        ([JobStatus.cancelled], JobStatus.succeeded),
        ([JobStatus.running, JobStatus.succeeded], JobStatus.cancelled),
    ],
)
async def test_illegal_status_transitions_are_refused(api: Api, path: list[JobStatus], new: JobStatus):
    job_id = (await api.start()).json()["id"]
    for step in path:
        api.store.transition(job_id, step, now=NOW)  # cancelled in a path is a plain transition
    before = api.store.get(job_id)
    with pytest.raises(IllegalTransition):
        api.store.transition(job_id, new, now=NOW + 1)
    assert api.store.get(job_id) == before


async def test_a_retry_counts_attempts_and_never_loses_them(api: Api):
    job_id = (await api.start()).json()["id"]
    for _ in range(2):
        api.store.transition(job_id, JobStatus.running, now=NOW)
        api.store.transition(job_id, JobStatus.queued, now=NOW)
    job = api.store.get(job_id)
    assert job is not None
    assert (job.status, job.attempts) == (JobStatus.queued, 2)


async def test_restart_fails_running_jobs_and_requeues_queued_ones(api: Api):
    running = (await api.start(key="a")).json()["id"]
    queued = (await api.start(key="b")).json()["id"]
    api.store.transition(running, JobStatus.running, now=NOW)
    api.runner.submitted.clear()

    async with api.app.router.lifespan_context(api.app):
        pass
    lost = api.store.get(running)
    assert lost is not None
    assert lost.status is JobStatus.failed
    assert lost.result is not None
    assert lost.result["summary"] == "interrupted by a service restart"
    assert api.runner.submitted == [queued]


def sleeper() -> "subprocess.Popen[bytes]":
    argv = [sys.executable, "-c", "import time; time.sleep(60)"]
    return subprocess.Popen(argv, start_new_session=sys.platform != "win32")


@pytest.mark.parametrize(("offset", "killed"), [(0.0, True), (-3600.0, False)])
async def test_restart_kills_the_process_of_a_running_job_and_only_that_one(api: Api, offset: float, killed: bool):
    job_id = (await api.start()).json()["id"]
    api.store.transition(job_id, JobStatus.running, now=NOW)
    process = sleeper()
    try:
        # An older start time: the pid now belongs to another process
        api.store.set_process(job_id, process.pid, psutil.Process(process.pid).create_time() + offset)
        async with api.app.router.lifespan_context(api.app):
            pass
        assert (not psutil.pid_exists(process.pid) or process.poll() is not None) is killed
    finally:
        process.kill()
        process.wait()


async def test_jobs_that_write_duckdb_run_one_at_a_time(api: Api, monkeypatch: pytest.MonkeyPatch):
    # Each run fails (exit 1) if the file of the other is there
    script = "import os, sys, time; os.close(os.open('lock', os.O_CREAT | os.O_EXCL)); time.sleep(0.5); os.remove('lock')"
    stub = ([sys.executable, "-c", script], api.settings.db_path.parent, None)
    monkeypatch.setattr(runner_module, "build_command", lambda job, settings: stub)  # pyright: ignore[reportUnknownLambdaType]
    ids = [(await api.start(key=key)).json()["id"] for key in ("a", "b", "c")]
    runner = SubprocessRunner(api.store, api.settings, api.clock)
    for job_id in ids:
        runner.submit(job_id)
    runner.duckdb_pool.shutdown(wait=True)

    jobs = [api.store.get(job_id) for job_id in ids]
    assert [(job.status, job.attempts) for job in jobs if job] == [(JobStatus.succeeded, 1)] * 3


async def test_runner_retries_a_failed_command_then_gives_up(api: Api, monkeypatch: pytest.MonkeyPatch):
    stub = ([sys.executable, "-c", "import sys; print('boom'); sys.exit(3)"], Path.cwd(), "some/artifact")
    monkeypatch.setattr(runner_module, "build_command", lambda job, settings: stub)  # pyright: ignore[reportUnknownLambdaType]
    job_id = (await api.start()).json()["id"]

    SubprocessRunner(api.store, api.settings, api.clock)._run(job_id)  # pyright: ignore[reportPrivateUsage]
    job = api.store.get(job_id)
    assert job is not None
    assert (job.status, job.attempts) == (JobStatus.failed, api.settings.max_attempts)
    assert job.result is not None
    assert (job.result["exit_code"], job.result["output_tail"].strip()) == (3, "boom")
    assert (await api.call("GET", f"/v1/jobs/{job_id}/result")).json()["status"] == "failed"


async def test_runner_marks_a_working_command_succeeded(api: Api, monkeypatch: pytest.MonkeyPatch):
    stub = ([sys.executable, "-c", "print('fine')"], Path.cwd(), None)
    monkeypatch.setattr(runner_module, "build_command", lambda job, settings: stub)  # pyright: ignore[reportUnknownLambdaType]
    job_id = (await api.start()).json()["id"]
    SubprocessRunner(api.store, api.settings, api.clock)._run(job_id)  # pyright: ignore[reportPrivateUsage]
    job = api.store.get(job_id)
    assert job is not None
    assert (job.status, job.attempts) == (JobStatus.succeeded, 1)


def test_commands_come_from_validated_fields_only(tmp_path: Path):
    settings = Settings(clients=CLIENTS, db_path=tmp_path / "j.sqlite3", olist_csv_dir=Path("dump"), repo_root=tmp_path)
    store = JobStore(settings.db_path)
    row, _ = store.create_job(
        key="k", body_hash="h", kind=JobKind.pipeline, params={"until": "2017-03"}, now=NOW
    )
    argv, cwd, artifact = runner_module.build_command(row, settings)
    assert argv[1:] == ["ingestion/pipeline.py", "--destination", "duckdb", "--until", "2017-03"]
    assert (cwd, artifact) == (tmp_path, None)

    parity, _ = store.create_job(key="p", body_hash="h", kind=JobKind.parity, params={"skip_load": True}, now=NOW)
    argv, _, artifact = runner_module.build_command(parity, settings)
    assert argv[1:] == ["-m", "tsql_parity.run", "--csv-dir", "dump", "--skip-load"]
    assert artifact == "tsql_parity/report.md"


def test_settings_refuse_a_short_or_missing_secret():
    with pytest.raises(ValueError, match="at least 32"):
        Client("ops", b"short", Role.operator)
    # Without API_CLIENTS the clients come from the store; the app refuses to start with none at all
    assert Settings.from_env({}).clients == ()
    one = json.dumps({"ops": {"secret": "s" * 40, "role": "operator"}})
    settings = Settings.from_env({"API_CLIENTS": one, "API_MAX_ATTEMPTS": "5"})
    assert settings.max_attempts == 5
    assert [(c.id, c.role) for c in settings.clients] == [("ops", Role.operator)]
    for bad in ["not json", "{}", '{"ops": {"secret": "' + "s" * 40 + '"}}', '{"Ops": {"secret": "' + "s" * 40 + '", "role": "admin"}}',
                '{"ops": {"secret": "' + "s" * 40 + '", "role": "root"}}']:
        with pytest.raises(ValueError):
            parse_clients(bad)
    with pytest.raises(ValueError, match="unique"):
        Settings(clients=(Client("a", b"s" * 40, Role.viewer), Client("a", b"t" * 40, Role.admin)))


# --- Clients and roles ----------------------------------------------------------------------


async def test_an_unknown_client_looks_like_a_wrong_secret(api: Api):
    unknown = await api.call("GET", "/v1/jobs/x", client="nobody", secret=b"n" * 40)
    wrong = await api.call("GET", "/v1/jobs/x", secret=b"w" * 40)
    assert unknown.status_code == wrong.status_code == 401
    assert unknown.json()["type"] == wrong.json()["type"] == "urn:olist-api:problem:bad-signature"
    assert unknown.json()["detail"] == wrong.json()["detail"]


async def test_the_client_id_is_required_and_part_of_the_signature(api: Api):
    headers = signed_headers(SECRET, "ops", "GET", "/v1/jobs/x", b"", now=NOW)
    del headers["X-Client-Id"]
    missing = await api.client.get("/v1/jobs/x", headers=headers)
    assert missing.json()["type"].endswith("missing-signature")

    # A request signed by ops but sent as ops2 (an operator too) does not pass
    headers = signed_headers(SECRET, "ops", "GET", "/v1/jobs/x", b"", now=NOW)
    swapped = await api.client.get("/v1/jobs/x", headers={**headers, "X-Client-Id": "ops2"})
    assert swapped.status_code == 401
    # Another client's secret under my own id
    assert (await api.call("GET", "/v1/jobs/x", secret=SECRETS["root"])).status_code == 401


async def test_a_viewer_reads_but_cannot_start_or_cancel(api: Api):
    job_id = (await api.start()).json()["id"]
    assert (await api.call("GET", f"/v1/jobs/{job_id}", client="reader")).status_code == 200
    assert (await api.call("GET", f"/v1/jobs/{job_id}/result", client="reader")).status_code == 409

    start = await api.start(key="viewer-key", client="reader")
    assert start.status_code == 403
    assert start.headers["content-type"] == "application/problem+json"
    assert start.json()["type"] == "urn:olist-api:problem:insufficient-role"
    parity = await api.call("POST", "/v1/parity/run", {}, key="p", client="reader")
    assert parity.status_code == 403
    cancel = await api.call("POST", f"/v1/jobs/{job_id}/cancel", client="reader")
    assert cancel.status_code == 403
    assert api.runner.submitted == [job_id]
    assert api.runner.cancelled == []
    job = api.store.get(job_id)
    assert job is not None
    assert job.status is JobStatus.queued


async def test_the_role_is_checked_after_the_signature(api: Api):
    forged = await api.call("POST", "/v1/jobs", {"kind": "pipeline"}, key="k", client="reader", secret=b"f" * 40)
    assert forged.status_code == 401


async def test_a_job_knows_its_client_and_keys_are_per_client(api: Api):
    first = (await api.start(key="same-key", client="ops")).json()
    second = await api.start(key="same-key", client="ops2")
    assert second.status_code == 202
    assert "Idempotent-Replayed" not in second.headers
    assert second.json()["id"] != first["id"]
    assert (first["owner"], second.json()["owner"]) == ("ops", "ops2")
    # The same key from the same client is still the same job
    again = await api.start(key="same-key", client="ops2")
    assert again.json()["id"] == second.json()["id"]


async def test_one_nonce_may_be_used_by_two_clients(api: Api):
    nonce = "shared-nonce-0123456789"
    assert (await api.call("GET", "/v1/jobs/x", nonce=nonce, client="ops")).status_code == 404
    assert (await api.call("GET", "/v1/jobs/x", nonce=nonce, client="reader")).status_code == 404
    assert (await api.call("GET", "/v1/jobs/x", nonce=nonce, client="reader")).status_code == 401


# --- Client management and key rotation ---------------------------------------------------


async def make_secret(api: Api, client_id: str) -> tuple[int, bytes]:
    response = await api.call("POST", f"/v1/clients/{client_id}/secrets", client="root")
    assert response.status_code == 201, response.text
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    return body["secret_id"], body["secret"].encode()


async def status_with(api: Api, client: str, secret: bytes) -> int:
    return (await api.call("GET", "/v1/jobs/x", client=client, secret=secret)).status_code


def first_secret_id(api: Api, client_id: str) -> int:
    return next(c for c in api.store.list_clients() if c.id == client_id).secrets[0].id


async def test_a_secret_rotates_without_a_gap(api: Api):
    old = SECRETS["ops"]
    assert await status_with(api, "ops", old) == 404  # signed fine, the job does not exist
    secret_id, new = await make_secret(api, "ops")
    # Both sign while the caller switches over
    assert await status_with(api, "ops", old) == 404
    assert await status_with(api, "ops", new) == 404
    revoked = await api.call("POST", f"/v1/clients/ops/secrets/{first_secret_id(api, 'ops')}/revoke", client="root")
    assert revoked.status_code == 200
    # The old secret is refused at once, the new one carries on
    assert await status_with(api, "ops", old) == 401
    assert await status_with(api, "ops", new) == 404
    live = [x for x in revoked.json()["secrets"] if x["revoked_at"] is None]
    assert [x["id"] for x in live] == [secret_id]


async def test_a_client_holds_two_live_secrets_at_most_and_never_zero(api: Api):
    await make_secret(api, "ops")
    third = await api.call("POST", "/v1/clients/ops/secrets", client="root")
    assert (third.status_code, third.json()["type"]) == (409, "urn:olist-api:problem:too-many-secrets")
    first = first_secret_id(api, "ops")
    assert (await api.call("POST", f"/v1/clients/ops/secrets/{first}/revoke", client="root")).status_code == 200
    again = await api.call("POST", f"/v1/clients/ops/secrets/{first}/revoke", client="root")
    assert (again.status_code, again.headers["Idempotent-Replayed"]) == (200, "true")
    only = next(x for x in again.json()["secrets"] if x["revoked_at"] is None)["id"]
    last = await api.call("POST", f"/v1/clients/ops/secrets/{only}/revoke", client="root")
    assert (last.status_code, last.json()["type"]) == (409, "urn:olist-api:problem:last-secret")
    assert await status_with(api, "ops", (await make_secret(api, "ops"))[1]) == 404


async def test_a_secret_of_another_client_or_an_unknown_one_is_404(api: Api):
    ops2 = first_secret_id(api, "ops2")
    wrong = await api.call("POST", f"/v1/clients/ops/secrets/{ops2}/revoke", client="root")
    assert (wrong.status_code, wrong.json()["type"]) == (404, "urn:olist-api:problem:client-not-found")
    assert (await api.call("POST", "/v1/clients/nobody/secrets", client="root")).status_code == 404
    assert (await api.call("POST", "/v1/clients/nobody/revoke", client="root")).status_code == 404


async def test_a_revoked_client_is_refused_at_once_and_stays_revoked_after_a_restart(api: Api, tmp_path: Path):
    assert await status_with(api, "ops", SECRETS["ops"]) == 404
    revoked = await api.call("POST", "/v1/clients/ops/revoke", client="root")
    assert revoked.status_code == 200
    assert revoked.json()["revoked_at"] is not None
    assert all(x["revoked_at"] is not None for x in revoked.json()["secrets"])
    assert await status_with(api, "ops", SECRETS["ops"]) == 401
    again = await api.call("POST", "/v1/clients/ops/revoke", client="root")
    assert again.headers["Idempotent-Replayed"] == "true"
    # The environment still lists ops, but the store knows it is revoked
    restarted = Api(tmp_path)
    assert (await restarted.call("GET", "/v1/jobs/x", client="ops")).status_code == 401
    assert (await restarted.call("POST", "/v1/clients/ops/secrets", client="root")).status_code == 404


async def test_a_rotation_survives_a_restart_and_the_old_env_secret_does_not_return(api: Api, tmp_path: Path):
    _, new = await make_secret(api, "ops")
    await api.call("POST", f"/v1/clients/ops/secrets/{first_secret_id(api, 'ops')}/revoke", client="root")
    restarted = Api(tmp_path)  # same API_CLIENTS as before: the old secret is still in it
    assert (await restarted.call("GET", "/v1/jobs/x", client="ops", secret=new)).status_code == 404
    assert (await restarted.call("GET", "/v1/jobs/x", client="ops")).status_code == 401


async def test_the_last_live_admin_cannot_be_revoked(api: Api):
    refused = await api.call("POST", "/v1/clients/root/revoke", client="root")
    assert (refused.status_code, refused.json()["type"]) == (409, "urn:olist-api:problem:last-admin")
    assert await status_with(api, "root", SECRETS["root"]) == 404
    created = await api.call("POST", "/v1/clients", {"id": "root2", "role": "admin"}, client="root")
    assert created.status_code == 201
    assert (await api.call("POST", "/v1/clients/root/revoke", client="root2", secret=created.json()["secret"].encode())).status_code == 200


async def test_an_admin_creates_a_client_whose_secret_is_shown_once(api: Api):
    created = await api.call("POST", "/v1/clients", {"id": "nightly", "role": "operator"}, client="root")
    assert created.status_code == 201
    assert created.headers["cache-control"] == "no-store"
    secret = created.json()["secret"].encode()
    assert len(secret) >= 32
    started = await api.call("POST", "/v1/jobs", {"kind": "pipeline"}, key="k", client="nightly", secret=secret)
    assert (started.status_code, started.json()["owner"]) == (202, "nightly")
    # An operator's role stops at jobs
    assert (await api.call("GET", "/v1/clients", client="nightly", secret=secret)).status_code == 403
    listing = (await api.call("GET", "/v1/clients", client="root")).json()
    assert secret.decode() not in json.dumps(listing)
    assert all("secret" not in x for c in listing for x in c["secrets"])
    assert {c["id"] for c in listing} == {"ops", "ops2", "reader", "root", "nightly"}
    reused = await api.call("POST", "/v1/clients", {"id": "nightly", "role": "viewer"}, client="root")
    assert (reused.status_code, reused.json()["type"]) == (409, "urn:olist-api:problem:client-exists")
    bad = await api.call("POST", "/v1/clients", {"id": "Bad Id", "role": "root"}, client="root")
    assert bad.status_code == 422


async def test_client_management_is_for_admins(api: Api):
    for client in ("ops", "reader"):
        for method, path in [("GET", "/v1/clients"), ("POST", "/v1/clients/ops2/secrets"), ("POST", "/v1/clients/ops2/revoke")]:
            body = {"id": "x", "role": "viewer"} if (method, path) == ("POST", "/v1/clients") else None
            assert (await api.call(method, path, body, client=client)).status_code == 403
    assert (await api.call("POST", "/v1/clients", {"id": "x", "role": "viewer"}, client="ops")).status_code == 403
    assert (await api.call("GET", "/v1/clients", client="root", secret=b"f" * 40)).status_code == 401


async def test_the_use_of_a_secret_is_recorded(api: Api):
    _, new = await make_secret(api, "ops")
    api.clock.now += 120
    await status_with(api, "ops", new)
    secrets = {x.id: x for x in next(c for c in api.store.list_clients() if c.id == "ops").secrets}
    assert secrets[first_secret_id(api, "ops")].last_used_at is None
    assert [x.last_used_at for x in secrets.values() if x.last_used_at] == [NOW + 120]


def test_the_app_needs_a_live_admin(tmp_path: Path):
    only_operator = Settings(clients=(CLIENTS[0],), db_path=tmp_path / "a.sqlite3")
    with pytest.raises(ValueError, match="no live admin"):
        create_app(only_operator, runner=FakeRunner())
    # Once the store has an admin, the environment may be empty
    create_app(Settings(clients=CLIENTS, db_path=tmp_path / "b.sqlite3"), runner=FakeRunner())
    create_app(Settings(db_path=tmp_path / "b.sqlite3"), runner=FakeRunner())


def test_a_signature_by_either_of_two_secrets_passes_a_third_does_not():
    first, second, third = b"a" * 40, b"b" * 40, b"c" * 40
    for signer, index in [(first, 0), (second, 1)]:
        headers = signed_headers(signer, "ops", "GET", "/x", b"", now=NOW)
        assert verify([first, second], "ops", headers, "GET", "/x", b"", now=NOW, window_seconds=300)[1] == index
    headers = signed_headers(third, "ops", "GET", "/x", b"", now=NOW)
    with pytest.raises(SignatureError):
        verify([first, second], "ops", headers, "GET", "/x", b"", now=NOW, window_seconds=300)


# --- Cancel ---------------------------------------------------------------------------------


async def cancel(api: Api, job_id: str, client: str = "ops") -> httpx.Response:
    return await api.call("POST", f"/v1/jobs/{job_id}/cancel", client=client)


async def test_cancel_a_queued_job(api: Api):
    job_id = (await api.start()).json()["id"]
    api.clock.now += 3
    response = await cancel(api, job_id)
    assert response.status_code == 200
    job = response.json()
    assert (job["status"], job["attempts"], job["started_at"]) == ("cancelled", 0, None)
    assert job["finished_at"].startswith("2027-01-15T08:00:03")
    assert api.runner.cancelled == [job_id]
    result = (await api.call("GET", f"/v1/jobs/{job_id}/result")).json()
    assert (result["status"], result["exit_code"], result["summary"]) == ("cancelled", None, "cancelled by ops")


async def test_cancel_a_running_job(api: Api):
    job_id = (await api.start()).json()["id"]
    api.store.transition(job_id, JobStatus.running, now=NOW)
    response = await cancel(api, job_id)
    assert response.status_code == 200
    assert (response.json()["status"], response.json()["attempts"]) == ("cancelled", 1)
    assert api.runner.cancelled == [job_id]


async def test_cancel_twice_is_the_same_answer_and_stops_once(api: Api):
    job_id = (await api.start()).json()["id"]
    first = await cancel(api, job_id)
    second = await cancel(api, job_id)
    assert second.status_code == 200
    assert second.json() == first.json()
    assert "Idempotent-Replayed" not in first.headers
    assert second.headers["Idempotent-Replayed"] == "true"
    assert api.runner.cancelled == [job_id]
    # Even an admin asking later changes nothing
    assert (await cancel(api, job_id, "root")).json() == first.json()


@pytest.mark.parametrize("final", [JobStatus.succeeded, JobStatus.failed])
async def test_a_finished_job_cannot_be_cancelled(api: Api, final: JobStatus):
    job_id = (await api.start()).json()["id"]
    api.store.transition(job_id, JobStatus.running, now=NOW)
    done = {"exit_code": 0, "summary": "s", "output_tail": "", "artifact": None}
    api.store.transition(job_id, final, now=NOW + 1, result=done)
    before = api.store.get(job_id)
    response = await cancel(api, job_id)
    assert response.status_code == 409
    assert response.json()["type"] == "urn:olist-api:problem:job-already-finished"
    assert api.store.get(job_id) == before
    assert api.runner.cancelled == []


async def test_only_the_owner_or_an_admin_cancels(api: Api):
    job_id = (await api.start(client="ops")).json()["id"]
    other = await cancel(api, job_id, "ops2")
    assert other.status_code == 403
    assert other.json()["type"] == "urn:olist-api:problem:not-your-job"
    job = api.store.get(job_id)
    assert job is not None
    assert job.status is JobStatus.queued
    assert api.runner.cancelled == []

    assert (await cancel(api, job_id, "root")).json()["status"] == "cancelled"


async def test_cancel_an_unknown_job_is_404(api: Api):
    response = await cancel(api, "no-such-job")
    assert response.status_code == 404
    assert response.json()["type"].endswith("job-not-found")


async def test_a_job_cancelled_while_queued_never_starts(api: Api, monkeypatch: pytest.MonkeyPatch):
    def refuse(*_: object) -> None:
        raise AssertionError("a cancelled job must not start a process")

    monkeypatch.setattr(runner_module, "build_command", refuse)
    job_id = (await api.start()).json()["id"]
    await cancel(api, job_id)
    SubprocessRunner(api.store, api.settings, api.clock)._run(job_id)  # pyright: ignore[reportPrivateUsage]
    job = api.store.get(job_id)
    assert job is not None
    assert (job.status, job.attempts) == (JobStatus.cancelled, 0)


async def test_a_restart_leaves_a_cancelled_job_alone(api: Api):
    job_id = (await api.start()).json()["id"]
    await cancel(api, job_id)
    api.runner.submitted.clear()
    async with api.app.router.lifespan_context(api.app):
        pass
    assert api.runner.submitted == []
    job = api.store.get(job_id)
    assert job is not None
    assert job.status is JobStatus.cancelled


async def test_cancel_kills_the_process_of_a_running_job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    sleeper = ([sys.executable, "-c", "import time; time.sleep(120)"], Path.cwd(), None)
    monkeypatch.setattr(runner_module, "build_command", lambda job, settings: sleeper)  # pyright: ignore[reportUnknownLambdaType]
    settings = Settings(clients=CLIENTS, db_path=tmp_path / "jobs.sqlite3")
    real = SubprocessRunner(JobStore(settings.db_path), settings)
    api = Api(tmp_path, runner=real)
    try:
        job_id = (await api.start()).json()["id"]
        process = None
        for _ in range(200):  # the pool thread starts the process
            process = real._processes.get(job_id)  # pyright: ignore[reportPrivateUsage]
            if process is not None:
                break
            await asyncio.sleep(0.05)
        assert process is not None, "the job never started"
        assert process.poll() is None

        response = await cancel(api, job_id)
        assert response.json()["status"] == "cancelled"
        for _ in range(200):
            if process.poll() is not None:
                break
            await asyncio.sleep(0.05)
        assert process.poll() is not None, "the process is still running after a cancel"
        # The runner thread ends without turning the cancel into a failure or a retry
        real.pool.shutdown(wait=True)
        job = api.store.get(job_id)
        assert job is not None
        assert (job.status, job.attempts) == (JobStatus.cancelled, 1)
        assert job.result is not None
        assert job.result["summary"] == "cancelled by ops"
    finally:
        real.shutdown()


def test_a_store_from_before_clients_gets_the_owner_column(tmp_path: Path):
    path = tmp_path / "old.sqlite3"
    db = sqlite3.connect(path)
    db.executescript(
        """
        CREATE TABLE jobs (id TEXT PRIMARY KEY, kind TEXT NOT NULL, params TEXT NOT NULL, status TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, created_at REAL NOT NULL, started_at REAL, finished_at REAL, result TEXT);
        INSERT INTO jobs (id, kind, params, status, created_at) VALUES ('old', 'pipeline', '{}', 'queued', 1.0);
        """
    )
    db.commit()
    db.close()
    job = JobStore(path).get("old")
    assert job is not None
    assert (job.owner, job.status) == (None, JobStatus.queued)


# --- OpenAPI schema -------------------------------------------------------------------------


def test_the_checked_in_schema_is_the_apps_schema():
    assert openapi.main.__module__ == "api.openapi"
    assert openapi.SCHEMA_PATH.read_text(encoding="utf-8") == openapi.render(openapi.build_schema()), (
        "api/openapi.json is out of date: run `uv run python -m api.openapi`"
    )


def test_the_schema_documents_signing_and_problem_responses():
    schema = openapi.build_schema()
    assert schema["components"]["securitySchemes"]["HMACSignature"]["name"] == SIGNATURE_HEADER
    create = schema["paths"]["/v1/jobs"]["post"]
    assert create["responses"]["409"]["content"]["application/problem+json"]["schema"] == {
        "$ref": "#/components/schemas/Problem"
    }
    assert create["security"] == [{"HMACSignature": []}]
    assert "security" not in schema["paths"]["/healthz"]["get"]
    assert {CLIENT_HEADER, TIMESTAMP_HEADER, NONCE_HEADER} <= set(schema["components"]["securitySchemes"]["HMACSignature"]["description"].replace(",", " ").split())


@pytest.fixture
def old_schema() -> dict[str, Any]:
    return json.loads(openapi.SCHEMA_PATH.read_text(encoding="utf-8"))


def changed(schema: dict[str, Any], edit: Any) -> dict[str, Any]:
    new = json.loads(json.dumps(schema))
    edit(new)
    return new


def test_no_change_is_not_breaking(old_schema: dict[str, Any]):
    assert check_openapi.verdict(old_schema, old_schema) == []


def test_additions_are_not_breaking(old_schema: dict[str, Any]):
    def edit(s: dict[str, Any]) -> None:
        s["components"]["schemas"]["Job"]["properties"]["labels"] = {"type": "string"}
        s["components"]["schemas"]["JobRequest"]["properties"]["note"] = {"type": "string"}
        s["paths"]["/v1/jobs/{job_id}/retry"] = {"post": {"responses": {"202": {"description": "ok"}}}}

    assert check_openapi.breaking_changes(old_schema, changed(old_schema, edit)) == []


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        (lambda s: s["paths"].pop("/v1/jobs"), "POST /v1/jobs: removed"),
        (lambda s: s["paths"]["/v1/jobs/{job_id}"]["get"]["responses"].pop("404"), "response 404 removed"),
        (lambda s: s["components"]["schemas"]["Job"]["properties"].pop("status"), "GET /v1/jobs/{job_id} 200.status: property removed"),
        (lambda s: s["components"]["schemas"]["Job"]["properties"]["attempts"].update(type="string"), "type ['integer'] -> ['string']"),
        (lambda s: s["components"]["schemas"]["JobRequest"]["required"].append("until"), "request.until: now required"),
        (lambda s: s["components"]["schemas"]["JobRequest"]["properties"].pop("select"), "request.select: property removed"),
        (lambda s: s["components"]["schemas"]["JobStatus"]["enum"].append("paused"), "enum value(s) added: ['paused']"),
        (lambda s: s["components"]["schemas"]["JobKind"]["enum"].remove("parity"), None),  # response-only: not breaking
        (
            lambda s: s["paths"]["/v1/jobs"]["post"].setdefault("parameters", []).append(
                {"name": "tenant", "in": "query", "required": True, "schema": {"type": "string"}}
            ),
            "parameter tenant (query) is now required",
        ),
    ],
)
def test_breaking_changes_are_found(old_schema: dict[str, Any], edit: Any, expected: str | None):
    found = check_openapi.breaking_changes(old_schema, changed(old_schema, edit))
    if expected is None:
        assert found == []
    else:
        assert any(expected in line for line in found), found


def test_a_breaking_change_needs_a_new_major_version(old_schema: dict[str, Any]):
    def drop_path(s: dict[str, Any]) -> None:
        s["paths"].pop("/v1/jobs")

    breaking = changed(old_schema, drop_path)
    assert check_openapi.verdict(old_schema, breaking)[0].startswith("breaking change without a new major version")
    breaking["info"]["version"] = "3.0.0"
    assert check_openapi.verdict(old_schema, breaking) == []
