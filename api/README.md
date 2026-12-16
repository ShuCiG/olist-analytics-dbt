# Job-control API

A thin FastAPI service over what the repo already runs: start a pipeline run, a dbt build or the T-SQL / Spark parity
check, follow its state, read the result. No business logic of its own. The point is the request handling:
signed requests, idempotency keys, a job state machine, `problem+json` errors and a schema that CI checks for
breaking changes. Decisions: D134.

| Call | What it does |
|---|---|
| `POST /v1/jobs` | start `{"kind": "pipeline", "until": "2017-03"}` or `{"kind": "dbt_build", "select": "marts"}`; header `Idempotency-Key`; 202 + the job |
| `POST /v1/parity/run` | start the parity check (`{"skip_load": false}`); 503 until `OLIST_CSV_DIR` is set |
| `POST /v1/jobs/{id}/cancel` | cancel a queued or running job (a running job's process is killed); 200 + the job, 200 again for a cancelled job, 409 for a finished one |
| `GET /v1/jobs/{id}` | `queued` / `running` / `succeeded` / `failed` / `cancelled`, owner, attempts, start and end time |
| `GET /v1/jobs/{id}/result` | exit code, summary, output tail, artifact path; 409 while the job is queued or running |
| `GET /healthz`, `GET /readyz` | liveness; readiness (the job store answers). Unsigned |

Jobs run on the local DuckDB file only: the API cannot start anything against BigQuery, Databricks or Snowflake.

## Run

```bash
export API_CLIENTS='{"ci": {"secret": "<48 random bytes>", "role": "operator"}}'   # see api/.env.example
export OLIST_CSV_DIR=<folder with the Olist CSVs>                                       # only for the parity endpoint
uv run uvicorn api.app:create_app --factory          # http://127.0.0.1:8000/docs
```

Job state lives in `data/api_jobs.sqlite3` (`API_DB_PATH`). A restart marks jobs that were running as failed
(`interrupted by a service restart`), kills their processes if they are still alive and runs the queued ones again.

`pipeline` and `dbt_build` jobs write the DuckDB file, which takes one writer: they run one at a time, in the order
they arrived. `API_WORKERS` (default 2) applies to the other jobs (parity).

## Clients and roles

`API_CLIENTS` is a JSON object, one entry per caller: `{"<id>": {"secret": "...", "role": "viewer|operator|admin"}}`. A secret is at least 32 bytes and belongs to one client; a client id is `a-z0-9_-`, 32 characters at most.

| Role | May |
|---|---|
| `viewer` | read a job and its result |
| `operator` | also start jobs and cancel the jobs it started |
| `admin` | also cancel any job |

Every job records its `owner`. Idempotency keys are per client: two clients may use the same key. An unknown client id and a wrong secret get the same 401. A role that is too low is a 403 (`insufficient-role`), cancelling another client's job a 403 (`not-your-job`).

## Managing clients and rotating a secret

`API_CLIENTS` only seeds the store (`API_DB_PATH`, tables `clients` and `client_secrets`): a client the store does not know is added at start-up, a known one is left alone, so a rotation or a revoke is not undone by the old value in the environment. After the first start `API_CLIENTS` may be dropped; the service needs at least one live `admin` in the store.

An admin manages clients over the API (secrets are made by the service, at least 48 random bytes, and shown once with `Cache-Control: no-store`; listings show ids and dates only):

| Call | Does |
|---|---|
| `GET /v1/clients` | clients, roles, secret ids with created / last used / revoked times |
| `POST /v1/clients` `{"id", "role"}` | new client, answer holds its secret |
| `POST /v1/clients/{id}/secrets` | start a rotation: a second live secret (at most 2, else 409) |
| `POST /v1/clients/{id}/secrets/{secret_id}/revoke` | end a rotation: that secret fails at once; the only live secret cannot be revoked (409) |
| `POST /v1/clients/{id}/revoke` | revoke the client and all its secrets; the last live admin cannot be revoked (409); the id is not reused |

Rotation without downtime: add a secret, give it to the caller, wait until `last_used_at` of the old one stops moving, revoke the old one. Both sign while the caller switches. Nonces and idempotency keys stay per client, whichever secret signed.

## Signing a request

Headers `X-Client-Id`, `X-Timestamp` (unix seconds), `X-Nonce` (16-64 characters of `A-Za-z0-9_-`, never reused by the client) and `X-Signature`: hex HMAC-SHA256 of `client
 timestamp
 nonce
 METHOD
 path?query
 body` with the client's secret. A timestamp more than 5 minutes off the server clock is refused, and so is a nonce seen before.

```python
import json, time, httpx
from api.signing import signed_headers

body = json.dumps({"kind": "dbt_build", "select": "marts"}).encode()
headers = signed_headers(secret, "ci", "POST", "/v1/jobs", body, now=time.time())
headers |= {"Content-Type": "application/json", "Idempotency-Key": "nightly-2026-11-25"}
httpx.post("http://127.0.0.1:8000/v1/jobs", content=body, headers=headers)
```

Retrying the same call (new nonce, same key and body) returns the same job (`Idempotent-Replayed: true`); the same
key with another body is a 409.

## Schema

`api/openapi.json` is generated (`uv run python -m api.openapi`) and checked in. Two checks: a pytest fails when the file
does not match the app, and on a PR `api/check_openapi.py origin/main` fails a breaking change (removed endpoint or
property, new required input, changed type, a response enum that grew) unless `info.version` gets a new major.
