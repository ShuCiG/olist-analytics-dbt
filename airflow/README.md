# Airflow + Cosmos

Local Airflow 3 (Docker Compose, LocalExecutor) that runs the ELT as an hourly
simulated feed: `apply_deletions` (pending deletion requests, D105: one small query when there
are none) → `dlt_ingest` (the next purchase month) → `has_new_orders` (skip dbt
when nothing arrived) → `elementary_tables` (Elementary's history tables, D38) →
`dbt` task group → `edr_report` (Elementary's report, see below) → `report`
(email, see below), plus `openlineage` (lineage to Marquez, see below), where the
dbt group is rendered by
[Cosmos](https://github.com/astronomer/astronomer-cosmos) in watcher mode: one
producer task runs `dbt source freshness` + a single `dbt build` for the whole
project, and every node (model run / its tests, seed, snapshot, source) is a
sensor task that shows that node's result from the producer's log.

| DAG | Writes to | Notes |
|---|---|---|
| `olist_elt_duckdb` | `data/airflow.duckdb` | writers (dlt, dbt producer) share a 1-slot pool `duckdb` (single writer) |
| `olist_elt_bigquery` | datasets `airflow_raw`, `airflow_staging`, ... | only when a GCP key is mounted; prod stays with GitHub Actions CD |

## Run

```bash
cp airflow/.env.example airflow/.env      # optional: GCP_KEY_FILE for the BigQuery DAG
GIT_SHA=$(git rev-parse HEAD) docker compose -f airflow/docker-compose.yml up -d --build
```

UI at http://localhost:8080, alert emails at http://localhost:8025 (Mailpit),
Elementary reports at http://localhost:8081, lineage at http://localhost:3000 (Marquez;
both below). DAGs start paused. No login (all
users admin), so every port is published on `127.0.0.1` only: other machines on the network can't reach them. The shared secrets (JWT, API
secret key, Fernet key) have fixed local defaults; set your own in `airflow/.env`
(see [.env.example](.env.example)).

### Image: code baked in, or live edit

The project code is **baked into the image** (prod-like): `airflow/Dockerfile` copies
`transform/`, `ingestion/`, `alerting/` and the DAGs, runs `dbt deps` and `dbt parse`
(the manifest Cosmos renders the DAGs from), and labels the image with its git commit
(`org.opencontainers.image.revision`, env `OLIST_GIT_SHA`). Only `data/` is mounted. The
running pipeline is therefore one known version of the code, not whatever the working
tree holds right now; a code change means a rebuild (`up -d --build`). `.dockerignore`
is an allowlist, so data, keys and `.env` never reach the image.

Every merge to `main` publishes the image to GHCR after the prod deploy, tagged by commit
and `latest` (CD job `publish-airflow-image`). Run a published version instead of
building, or roll back to an older one:

```bash
export OLIST_AIRFLOW_IMAGE=ghcr.io/shucig/olist-airflow:<commit sha>
docker compose -f airflow/docker-compose.yml pull airflow-init
docker compose -f airflow/docker-compose.yml up -d
```

**Dev mode** mounts the repo over the baked code, so edits to DAGs, models and the
pipeline are live; `airflow-init` then rebuilds dbt packages and the manifest from the
working tree (re-run it after adding or removing models / tests):

```bash
docker compose -f airflow/docker-compose.yml -f airflow/docker-compose.dev.yml up -d --build
docker compose -f airflow/docker-compose.yml -f airflow/docker-compose.dev.yml run --rm airflow-init
```

## Elementary report

After every run that built dbt, `edr_report` renders Elementary's report (test and run
history, anomaly charts, model and test timings, lineage; D38) from that warehouse's
`elementary` schema, as CD does for prod on GitHub Pages. One report per DAG, written
to `data/elementary/airflow_<warehouse>/index.html`, three ways to open it:

- **In the Airflow UI:** Browse → *Elementary (DuckDB)* / *Elementary (BigQuery)*: the
  report embedded in the UI (plugin [`plugins/elementary_reports.py`](plugins/elementary_reports.py)).
  The API server serves the files itself at http://localhost:8080/elementary-reports/.
- **On its own port:** http://localhost:8081/airflow_duckdb/, `/airflow_bigquery/`
  (service `elementary-reports`, Python's static file server in the same image). The
  OK email links here.
- **As a file:** `data/elementary/airflow_<warehouse>/index.html`.

The CLI lives in its own venv in the image (`/opt/edr-venv`, from the hash-pinned
[`.github/edr-requirements.txt`](../.github/edr-requirements.txt) CD uses too): in the
project venv it would downgrade `networkx`. It also runs after a failed build (the
report shows the failure), not when dbt was skipped. A failing `edr` ends the task
*skipped*, not failed: a broken report doesn't fail the run or send a FAILED email.
Only the open source report's pages work: Data Health, Catalog, Incidents, Test
Configuration, Environments, Alert Rules and Pull Requests in its menu link to
Elementary Cloud.

## Lineage (OpenLineage → Marquez)

Every run sends [OpenLineage](https://openlineage.io/) events to a local
[Marquez](https://marquezproject.ai/) (D87): UI at http://localhost:3000, API at
http://localhost:5000 (services `marquez`, `marquez-web`, `marquez-db`). Pick the
namespace `olist_airflow` for jobs; datasets sit in the warehouse's namespace
(`duckdb:///opt/project/data/airflow.duckdb`, `bigquery`). One graph per warehouse:

`olist_elt_<warehouse>.dlt_ingest` → raw tables → one job per dbt model (staging →
intermediate → marts, snapshot included) → marts, every model job a child of the DAG
run. Datasets carry their schema, the dbt tests' results and, per column, the columns
it is computed from (column lineage: click a column in a dataset's page).

- **Airflow tasks:** the OpenLineage provider that ships with the base image; transport
  and namespace in `docker-compose.yml`.
- **dlt:** has no OpenLineage support; `dlt_ingest` is a `RawLoadOperator`
  ([`dags/olist_lineage.py`](dags/olist_lineage.py)) that reports the raw tables
  (the dbt sources) as its outputs, named as the dbt integration names them.
- **dbt:** Cosmos parses the producer's `dbt build` artifacts into one event per model,
  but sends them merged into the producer task's event: one job reading and writing
  every table. The producer's Cosmos `callback` keeps them one per model and adds column
  lineage from sqlglot ([`lineage/columns.py`](../lineage/columns.py)): OpenLineage's
  own parser stops at the `select *` of dbt's import CTEs. The `openlineage` task sends
  them, beside `edr_report`: Marquez takes 1–3 minutes for a build's events, nothing in
  the run waits for it. Cosmos' task events are off
  (`AIRFLOW__OPENLINEAGE__EMISSION_POLICY`).
- **Dashboard:** the dbt exposure `olist_dashboard` is a job of its own,
  `olist_elt_bigquery.olist_dashboard`, reading the marts listed in its `depends_on`
  ([`lineage/exposures.py`](../lineage/exposures.py)), one run per DAG run that built
  dbt (D88). BigQuery DAG only: the live app reads `airflow_marts`, while the local
  dashboard reads `data/olist.duckdb`, not the DuckDB DAG's file.

Without Marquez (or with `OPENLINEAGE_DISABLED=true` in `airflow/.env`) the tasks run
as before; a failed send only logs a warning. A failed build sends its model events
too (D89): the failed model as FAILED, the models built before it as COMPLETED, the
ones dbt skipped behind it nothing. Not on BigQuery: its producer retries, the sensors
rebuild the failed nodes, and a FAIL event from the first attempt would stay in
Marquez after the heal. Nodes rebuilt by a sensor's own run send no events.

## Schedule: a simulated live feed

Olist is a static 2016-2018 dump, so "new data" is replayed (D28). The DAGs run
`@hourly` (`catchup=False`, `max_active_runs=1`) and every run loads **the next
purchase month that has orders** (`pipeline.py --next`; the cursor is in dlt
state, empty months such as 2016-11 are skipped):

| Run | Loads | dbt |
|---|---|---|
| 1st after unpausing an empty warehouse | 2016-09 (4 orders) | builds |
| next ones | 2016-10, 2016-12, 2017-01, ... one month each | builds |
| after 2018-10 (~25 runs, about a day) | a **generated** month (2018-11, 2018-12, ...) once a day | builds |
| the hourly runs in between | nothing, `orders_loaded=0` | skipped by `has_new_orders` |

After the dump the feed goes on with generated months (D112, `ingestion/synthetic.py`):
each is drawn from the dump's own orders of the same calendar month, with new order,
customer and some seller ids, and flagged `_is_synthetic` in raw (`fct_orders.is_synthetic`).
`--synthetic-every-hours 24` loads one when the last load of orders is a day old, so a
generated month comes about once a day and never piles up while the machine is off.
The runs in between stay green, the dlt load and dbt are skipped (D49: an idle run
reads only the feed status, one cached BigQuery query). Prod and CI load the dump
alone. The feed ends 12 months after the dump (`--synthetic-max-months 12`, D116: the last
generated month is 2019-10); after it every run skips and, once the last load is a day old,
the `STALE` email reports it (see below). Should the feed stop earlier (a failing run),
`_loaded_at` stops moving and the same email reports it.

Catch up faster with a manual run that loads up to a month at once (the `until`
param always runs dbt):

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger olist_elt_duckdb --conf '{"until": "2017-06"}'
```

Start the feed over: a manual run with `{"full_refresh": true}` drops the raw
tables + dlt state and loads the first month (add `until` to load more).

## Email alerts

At most one report email per run, plus a SCHEMA email when the load added source
columns. [dags/olist_alerts.py](dags/olist_alerts.py) is the
Airflow side (callback, `report` and `schema_report` tasks, Variables, SMTP); what an email says is decided
in [alerting/airflow_emails.py](../alerting/airflow_emails.py), which has no Airflow
imports and is unit-tested (`uv run pytest`, [tests/](../tests/)):

| When | Subject | Sent by |
|---|---|---|
| a task failed | `[olist_elt_duckdb] FAILED: dlt_ingest in run <run_id>` with the error and the task's last output lines; any dbt failure → `FAILED: dbt build (ERROR=1)` with dbt's end-of-run summary (each failed node + message, warnings); params, links to the log and the run | DAG `on_failure_callback` (once per run, not per task) |
| new orders loaded (or a manual `until` / `full_refresh` rebuild) | `OK: +800 orders, data up to 2017-01, 3 dbt warnings` + summary table, dbt totals (`PASS=120 WARN=3 ...`) and each warn-level test with its row count | `report` task |
| no new orders for `olist_stale_after_hours` (default 24, = source `warn_after`) | `STALE: no new orders for 25 h (data up to 2018-10)` | `report` task, then about once a day while stale |
| an OK run where a watched metric moved by `olist_metric_drift_threshold` or more | the OK subject gains `, revenue +53%`, and the email a block per metric: the top 3 members of the 2 most telling dimensions, `mix` / `rate` for ratio metrics (D110) | `metric_drivers` task, read by `report` |
| an OK run took more than 2x the median of the last runs of its kind (#341, D144) | the OK subject gains `, slow run (25.0 min vs median 10.0 min)`; every OK / STALE email shows a `Run duration` row | `report` task |
| nothing new, not stale yet | no email | |
| the load added columns to a raw table (D61) | `SCHEMA: 1 new source column in orders` with each `raw.<table>.<column>` and the next steps | `schema_report` task, right after `dlt_ingest` (also when dbt fails or is skipped) |

The summary comes from the feed status that `pipeline.py` prints as the ingest's
last line (orders loaded, orders in raw, latest order, when orders last arrived).
Emails are styled HTML (status-colored header, details table, buttons;
[alerting/email_html.py](../alerting/email_html.py), shared with the CI emails).
Data-test findings are explained in business words: each warn test has a
`description` (what is wrong, impact, what to do) and `meta.alert_unit` in its yml,
and the email shows e.g. "278 customers — Customers whose zip code is missing from
the geolocation reference ..." ([alerting/dbt_summary.py](../alerting/dbt_summary.py),
descriptions from `target_airflow/manifest.json`, built into the image: rebuild it after editing them).

Settings (Admin → Variables in the UI, no restart; `airflow-init` creates them with
the defaults when missing and never overwrites them):

- `olist_alert_emails` — comma-separated recipients (default `data-team@olist.local`)
- `olist_stale_after_hours` — stale threshold in hours (default 24)
- `olist_metric_drift_threshold` / `olist_metric_drift_min_orders` — when an OK email explains a
  metric (D110): relative change of revenue, orders, average order value or late delivery
  rate, latest month vs the one before (default 0.10), and orders in the earlier month (default 100).
- `olist_run_seconds_<warehouse>_built` / `_idle` — written by the `report` task: durations (s) of the
  last 20 runs that rebuilt dbt / that found nothing to build. The median needs 5 runs; delete to start over.
- `olist_stale_reminded_at_duckdb` / `_bigquery` — written by the `report` task: when the
  last STALE email went out (about one a day, whatever hours the machine runs; D74).
  Delete it to get a reminder on the next stale run

Transport: connection `smtp_default`, from env `AIRFLOW_CONN_SMTP_DEFAULT`. By
default it points at **Mailpit** (service in docker-compose): it catches every
email, nothing leaves the machine, inbox at http://localhost:8025. Real email:
set `SMTP_CONN` in `airflow/.env` (Gmail example with an app password in
[.env.example](.env.example)) and `up -d` again.

Components share a Fernet key (`AIRFLOW__CORE__FERNET_KEY`): without it each
container encrypts Variables with its own random key, and a Variable set in one
reads as missing in the others (recipients silently fell back to the default).

## Failures and re-runs

Mid-feed, a failed dbt step heals itself: the next hourly run loads the next month
and builds everything, including the failed month's rows (the incremental model's
`_loaded_at` cursor is still behind them). After the last month no run brings new
data, so the run after a failed scheduled run builds anyway (`has_new_orders`): a
failing build keeps failing (and emailing) every hour until it is fixed. To re-run
by hand, use a **new** manual run with `until`, not Clear:

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger olist_elt_duckdb --conf '{"until": "2018-10"}'
```

Why: a Cosmos watcher producer never runs twice — on attempt 2+ it skips itself,
and each node task then runs its own `dbt` command for its node. On DuckDB those
run outside the 1-slot pool and fail on the file lock (the data is safe, the run
is not). A new run starts at attempt 1. It is idempotent: dlt's cursor is already
past that month (nothing is reloaded), dbt rebuilds tables/views and merges the
incremental model. Retries are off (`retries=0`) on the DuckDB DAG for the same reason.

The BigQuery DAG retries every task once (D53): transient GCP errors (an HTML 403
from Google's front end, `SSLEOFError` on a job insert) used to fail whole runs,
and the client libraries don't retry them. `dlt_ingest` reruns after 1 min (merge
+ cursor: idempotent). In dbt the same path as above is used on purpose: the
producer skips its retry at once, and each failed node task (plus the nodes dbt
skipped behind it) runs its own `dbt run/test --select <node>` on its retry. A
node task retried while the producer still runs would read its old failed status
again, so its retry first waits for the producer to finish (`wait_for_producer`;
the producer is cut off after 20 min). These node runs skip Elementary's uploads:
parallel ones collided on its tables. A real failure (failing test, SQL error)
fails again on the retry: the run still fails, with one email, a few minutes later.

## BigQuery DAG

Put the service-account key path in `airflow/.env` (`GCP_KEY_FILE=...`, see `.env.example`) and
recreate the stack (`up -d`). The DAG writes `airflow_raw` (dlt) and `airflow_staging`, `airflow_marts`,
... (dbt target `airflow`), never prod. Reset it (empties all `airflow*` datasets: drops every table and view
but keeps the datasets, which Terraform owns with their grants, `infra/`; guarded to targets `ci` / `airflow`):

```bash
cd transform && uv run dbt run-operation drop_isolated_datasets --target airflow
```

The dlt cursor lives in `airflow_raw` and in the `dlt-pipelines` volume; after emptying the datasets also
clear it: `docker compose -f airflow/docker-compose.yml exec airflow-scheduler rm -rf /home/airflow/.dlt/pipelines/olist_bigquery_airflow_raw`.

## Params

Params on a manual run: `until` (`YYYY-MM`, load up to that month at once instead
of the next one; dbt always runs) and `full_refresh` (drop raw tables + dlt state,
rebuild incremental models). A manual run without params behaves like a scheduled
one.

## Design notes

- dbt and dlt run from `/opt/project-venv`, built from `uv.lock` (same versions as
  local dev and CI, no clash with Airflow's dependencies). Cosmos calls dbt as a
  subprocess (`ExecutionMode.WATCHER`, `InvocationMode.SUBPROCESS`).
- Watcher mode, measured on months 2016-09 and 2016-10 from an empty warehouse:
  DuckDB 29.1 / 28.0 → 5.6 / 5.7 min per month, BigQuery 18.9 → 8.9 / 6.1 min.
  One-task-per-node (`ExecutionMode.LOCAL`) paid dbt startup + project parse in
  every task (~36 s per task, one at a time on DuckDB); now it's paid once per run,
  and dbt's own threads run independent nodes in parallel (one process = one
  DuckDB writer). Sensor tasks are deferrable: running → deferred → running while
  the producer works is expected.
- Watcher specifics in the DAG: no `TestBehavior.BUILD` (the build *is* the
  producer) → `AFTER_EACH`, a run + a test sensor per model; multi-parent tests
  not detached (the producer reports tests per model, a detached test sensor gets
  no status); freshness never skips nodes (`no_freshness_skips`: warn-only, D18);
  unit tests excluded (CI checks them).
- Partial parse (D50): Elementary's clock changes every run (the month just
  loaded). It reaches dbt as env `OLIST_AS_OF`, read by the var in
  `dbt_project.yml`, not as `--vars`: changed `--vars` make dbt drop its partial
  parse, and every dbt call of the run (elementary_tables, freshness, build) paid
  a full parse (15–22 s). Warm DuckDB run 3.4 → 2.75 min.
- Caches on a volume (D55): Cosmos keeps the producer's `partial_parse.msgpack` in
  `/opt/dbt-cache/cosmos/<dag>__dbt` (`AIRFLOW__COSMOS__CACHE_DIR`), elementary_tables
  in `/opt/dbt-cache/elementary_<warehouse>`, both on the `dbt-cache` volume: the
  first run after a recreated container (new image) no longer parses in full
  (6.4 → 3.8 min). Only a new stack's very first run does.
- `airflow-init` drops those caches when the dbt project's files changed (hash in
  `/opt/dbt-cache/project_hash`, `airflow/reset_dbt_cache.py`, D114): dbt 1.12's
  partial parse duplicates the v2 metrics of an edited YAML file. Such an upgrade pays
  one full parse per cache; a code-only image keeps them.
- The image patches one condition in Airflow's scheduler (`airflow/patches/scheduler_resume.py`,
  D115): a deferred watcher task whose trigger fires within seconds was failed by the stale executor
  success of its pre-deferral exit (`state mismatch` in the audit log, apache/airflow#71580). The build
  fails when the patched code changes; drop the patch once an Airflow release covers `RUNNING`.
- The producer's `dbt source freshness` call skips Elementary's artifacts upload
  (`dbt_project.yml`, per command: the build right after uploads them): 37.5 → 13.3 s.
- The DAG *graph* comes from `transform/target_airflow/manifest.json` (Cosmos
  `LoadMode.DBT_MANIFEST`, no `dbt ls` per parse), built into the image; in dev
  mode `airflow-init` rebuilds it from the mounted repo.
- `airflow-init` migrates the metadata DB, creates the `duckdb` pool and the alert
  Variables, resets stale dbt caches (dev mode: also `dbt deps` and `dbt parse`).
