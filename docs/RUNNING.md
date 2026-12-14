# Running the project

Everything runs locally on DuckDB with no account or key; BigQuery, Databricks and Airflow are optional.
Requirements: [uv](https://docs.astral.sh/uv/) (Python 3.12 is installed by it), Docker for Airflow.

- [Local build (DuckDB)](#local-build-duckdb)
- [Data arriving month by month](#data-arriving-month-by-month)
- [SCD2 snapshot demo](#scd2-snapshot-demo)
- [Data product checks](#data-product-checks)
- [Semantic layer queries](#semantic-layer-queries)
- [Observability report (Elementary)](#observability-report-elementary)
- [Project evaluator](#project-evaluator)
- [dbt v2 parse check](#dbt-v2-parse-check)
- [Review labels](#review-labels)
- [Dashboard](#dashboard)
- [BigQuery](#bigquery) (cost per dbt node, PR data diff)
- [Databricks](#databricks)
- [Airflow](#airflow)
- [Development hooks](#development-hooks)
- [Security review (`/audit`)](#security-review-audit)
- [Terraform drift alert](#terraform-drift-alert)
- [BigQuery sharing listing](#bigquery-sharing-listing)
- [Service account keys](#service-account-keys)
- [SCHEMA email (source column changes)](#schema-email-source-column-changes)

## Local build (DuckDB)

```bash
uv sync                               # Python 3.12 + dependencies
uv run python ingestion/pipeline.py   # download Olist (Kaggle, no token needed), load data/olist.duckdb schema raw

cd transform
uv run dbt deps
uv run dbt build                      # seed + snapshot + 38 models + 285 data tests + 15 unit tests, plus Elementary's models
uv run dbt docs generate && uv run dbt docs serve
cd ..
uv run pytest                         # Python tests in tests/: pipeline, dbt summary parser, alert decisions (no data needed)
uv run pytest data-product dashboard  # data product checks, dashboard tests (need the built marts)
```

## Data arriving month by month

The dump is static; dlt state remembers the last loaded month, so loads can be replayed in chunks:

```bash
uv run python ingestion/pipeline.py --full-refresh --until 2017-06   # orders up to June 2017
uv run python ingestion/pipeline.py --until 2017-07                  # adds July 2017 only
uv run python ingestion/pipeline.py --next                           # adds the next month with orders
uv run python ingestion/pipeline.py                                  # adds the rest; re-run = no-op
cd transform && uv run dbt source freshness                          # checks raw `_loaded_at`
uv run dbt build        # after each chunk: fct_order_items merges only the new rows
```

After the dump (D112), generated months (`ingestion/synthetic.py`, flagged `_is_synthetic` in raw,
`fct_orders.is_synthetic`):

```bash
uv run python ingestion/pipeline.py --until 2019-03 --synthetic-every-hours 24   # 2018-11 .. 2019-03 at once
uv run python ingestion/pipeline.py --next --synthetic-every-hours 24            # one more, if the last load is a day old
uv run python ingestion/pipeline.py --next --synthetic-every-hours 0             # one more, now
uv run python ingestion/pipeline.py --next --synthetic-every-hours 0 --synthetic-max-months 12  # ... not past 2019-10 (what Airflow runs)
```

A month comes out the same on every run. After a change to the generator (`synthetic.VERSION` bumped) the loader
refuses to add to a warehouse holding older generated months: reload once with `--full-refresh`.

## SCD2 snapshot demo

`snap_sellers` keeps the history of seller location (`check` strategy on zip / city / state,
`hard_deletes: new_record`). Sellers never change in the dump, so prod holds one version each. To see versions:

```bash
# change a city and delete a seller in raw, then snapshot
uv run python -c "import duckdb; c = duckdb.connect('data/olist.duckdb'); c.execute(\"update raw.sellers set seller_city = 'campinas' where seller_id = '0015a82c2db000af6aaaf3ae2ecb0532'\"); c.execute(\"delete from raw.sellers where seller_id = '001cca7ae9ae17fb1caed9dfb1094831'\")"
cd transform && uv run dbt build -s snap_sellers+ && cd ..
uv run python ingestion/pipeline.py --full-refresh   # reload restores both (without the flag: "load skipped", no new months)
cd transform && uv run dbt build -s snap_sellers+    # snapshot + dim_sellers_history + the point-in-time fact
```

| seller | city | dbt_valid_from | dbt_valid_to | dbt_is_deleted |
|---|---|---|---|---|
| 0015a8… | santo andre | 08:28:05 | 08:28:53 | False |
| 0015a8… | campinas | 08:28:53 | 08:29:23 | False |
| 0015a8… | santo andre | 08:29:23 | *null* | False |
| 001cca… | cariacica | 08:28:05 | 08:28:53 | False |
| 001cca… | cariacica | 08:28:53 | 08:29:23 | True |
| 001cca… | cariacica | 08:29:23 | *null* | False |

A reload with no changes adds no versions (dlt metadata columns are not compared).

`dim_sellers_history` turns the snapshot into contiguous ranges (2026-10-24 run, times local):

| seller | version | city | valid_from | valid_to | is_current | is_deleted |
|---|---|---|---|---|---|---|
| 0015a8… | 1 | santo andre | 1900-01-01 | 10:11:33 | false | false |
| 0015a8… | 2 | campinas | 10:11:33 | 10:13:36 | false | false |
| 0015a8… | 3 | santo andre | 10:13:36 | 9999-12-31 | true | false |
| 001cca… | 1 | cariacica | 1900-01-01 | 10:11:33 | false | false |
| 001cca… | 2 | cariacica | 10:11:33 | 10:13:36 | false | true |
| 001cca… | 3 | cariacica | 10:13:36 | 9999-12-31 | true | false |

The first version starts at 1900-01-01, not at the snapshot time (`recorded_at`): the snapshot started years after
the orders. `fct_order_items_seller_as_of` gives the 242 items of these two sellers (orders from 2017–2018)
version 1, with `is_seller_version_current = false`; `fct_order_items` → `dim_sellers` shows today's version.

## Data product checks

```bash
uv run datacontract test data-product/contracts/olist-raw.odcs.yaml --server local    # input contract on raw
uv run datacontract test data-product/contracts/olist-marts.odcs.yaml --server local  # output contract on marts
# --server prod / live: BigQuery datasets marts / airflow_marts (needs BigQuery Read Session User)
uv run python data-product/check_compatibility.py origin/main   # versioning rule, as on a PR
uv run python data-product/build_site.py site/data-product      # product page + contract catalog
```

On Windows set `PYTHONUTF8=1` (the CLI prints emoji the console code page can't encode).

## Fault injection

```bash
cd transform && uv run dbt deps && cd ..
uv run pytest fault_injection                       # all scenarios, ~13 min (4 at a time)
uv run pytest fault_injection -k missing_payments   # one scenario: baseline + its build
```

DuckDB in a temp dir, no network. Not part of plain `uv run pytest`. A new defect: a function and a `Scenario` in
`fault_injection/scenarios.py`, a row in the README table. A REST feed outage is a `Scenario(outage=...)` (a key of `feeds.OUTAGES`). `fault_injection/test_deletion.py` (a deletion request
end to end, D105) shares the baseline: `uv run pytest fault_injection/test_deletion.py`, ~5 min.

## Job-control API

```bash
export API_CLIENTS="{\"me\": {\"secret\": \"$(python -c 'import secrets; print(secrets.token_urlsafe(48))')\", \"role\": \"admin\"}}"   # see api/.env.example
uv run uvicorn api.app:create_app --factory       # http://127.0.0.1:8000/docs
uv run pytest tests/test_api.py                   # ~15 s, no pipeline or dbt process starts
bash tsql_parity/docker_run.sh api                # parity endpoint with the real runner (needs the parity run first, see below)
uv run python -m api.openapi                      # regenerate api/openapi.json after an API change
uv run python api/check_openapi.py origin/main    # breaking-change check (CI runs it on PRs)
```

Signing and the calls: `api/README.md`. A breaking schema change needs a new major `info.version` (`API_VERSION` in `api/app.py`).

## T-SQL to Spark parity

```bash
export OLIST_CSV_DIR=<folder with the Olist CSVs>            # kagglehub cache, versions/2
docker compose -f tsql_parity/docker-compose.yml up -d --wait   # SQL Server 2022 (port 14330)
uv run python -m tsql_parity.run --csv-dir "$OLIST_CSV_DIR"     # ~3 min, writes tsql_parity/report.md, exit 1 on a deviation
uv run pytest tsql_parity                                       # one test per semantic difference
```

Needs Java 17 or 21. On Windows Spark also needs `winutils`: run `bash tsql_parity/docker_run.sh run|pytest`
instead (a Linux container reaches SQL Server through `host.docker.internal`). Differences: `docs/tsql-spark-differences.md`.

## Trino over Delta tables

```bash
export OLIST_CSV_DIR=<folder with the Olist CSVs>
docker compose -f trino_lakehouse/docker-compose.yml up -d --wait   # Trino 470 (127.0.0.1:8090) + Hive Metastore, first start ~5 min
uv run python -m trino_lakehouse.lake --csv-dir "$OLIST_CSV_DIR"     # Spark writes Delta into trino_lakehouse/warehouse, Trino registers it
uv run pytest trino_lakehouse                                       # paid total = dbt / CSV; analyst denied the PII columns
```

On Linux create the folder first (`mkdir -p trino_lakehouse/warehouse && chmod 777 trino_lakehouse/warehouse`): Docker would
create it owned by root. Spark needs Java 17 or 21; on Windows write the tables in a Linux container as in the parity section (`--skip-spark`
afterwards registers them from the host, `TRINO_URL=http://host.docker.internal:8090` from inside a container). Rules:
`trino_lakehouse/etc/rules.json`; try them with `docker exec trino_lakehouse-trino-1 trino --user analyst --execute "..."`.
Detail: `trino_lakehouse/README.md`.

## Iceberg spike: Spark, Trino and ClickHouse on one table

```bash
uv run python -m iceberg_lakehouse.spike --csv-dir "$OLIST_CSV_DIR"   # ~10 min, Docker with ~5 GB free, not in CI
```

It starts Apache Polaris and an S3 store, runs the operation matrix and writes `iceberg_lakehouse/results.json`.
Detail and results: `iceberg_lakehouse/README.md`.

## Privacy demo

```bash
uv run python -m privacy.demo --csv-dir <folder with the Olist CSVs>   # review score per state and order band, k = 5
uv run pytest tests/test_privacy.py                                    # attack tests (seconds)
```

k and l: `privacy/config.toml`. Salts: `PRIVACY_LINKAGE_SALT`, `PRIVACY_SALT_ORDERS`, `PRIVACY_SALT_REVIEWS` (hex, 32+ bytes), random per run when unset.

## Spark tuning benchmark

```bash
OLIST_CSV_DIR=<folder with the Olist CSVs> bash spark_bench/docker_run.sh                 # ~25 min, writes spark_bench/results.json
OLIST_CSV_DIR=<folder> bash spark_bench/docker_run.sh --scale 2 --only skew            # quick check (one experiment, small data)
```

Runs in a Linux container (Spark on Windows needs `winutils`). Stop other heavy work first (for example the local
Airflow stack: `docker compose -f airflow/docker-compose.yml stop`, later `start`): timings on a shared 4-core
machine are noisy. Results and verdicts: `docs/spark-benchmarks.md`. Not part of CI: too long and too noisy.

## Deletion requests (GDPR)

A person's erasure request (D105). In prod it is two actions:

```bash
cd transform
uv run dbt run-operation request_deletion --target prod --args "{customer_unique_id: <id>}"   # as the owner
gh workflow run ci-cd.yml --ref main                                                          # or wait for the next deploy
```

The deploy applies the pending requests before its load, builds prod in full and runs the check; its summary lists
the rows deleted per table (no id). The Airflow BigQuery replay reads the same request table and does the same in
its next hourly run (`apply_deletions` before `dlt_ingest`, `check_deletions` after the build), with no manual step.
A warehouse's applied requests are in `<raw>.deletion_log` (when, how many people and rows; no ids); the loader
leaves the people of applied requests out of every later load.

By hand, on any target (local DuckDB: each file has its own `pii_keys.deletion_requests`, `DBT_DUCKDB_PATH` picks
the file):

```bash
cd transform
uv run dbt run-operation request_deletion --args "{customer_unique_id: <id>}"
uv run dbt run-operation apply_deletion_requests                                 # not while a load runs on this raw
uv run dbt build --select source:olist+ --exclude config.materialized:bqml_model
uv run dbt run-operation check_deletion_requests                                 # fails while anyone is left
```

- Another request table: `OLIST_DELETION_REQUESTS=<schema>.<table>`, read by the loader and dbt alike.
- After a warehouse's first applied request its loads require the request table: a load fails before writing when
  the table is missing (dropped, renamed, mistyped `OLIST_DELETION_REQUESTS`) instead of bringing everyone back.
  Nothing to set: the loader sees the applied request in `<raw>.deletion_log`. Optional, stricter:
  `OLIST_DELETION_REQUESTS_REQUIRED=<destinations>` (comma-separated: `bigquery`, `duckdb`; for Airflow in
  `airflow/.env`) also covers a raw dataset dropped together with its log.
- Deleted rows stay readable through BigQuery time travel for 48 h on the person datasets (`infra/datasets.tf`),
  then 7 days of fail-safe.

## Semantic layer queries

```bash
cd transform
uv run dbt parse     # writes target/semantic_manifest.json
uv run mf list metrics
uv run mf query --metrics revenue,average_order_value --group-by metric_time__month --start-time 2018-01-01
uv run mf query --saved-query late_delivery_by_state --order -delivered_orders
uv run mf query --metrics revenue --group-by metric_time__year --explain   # show the generated SQL
uv run mf query --metrics item_revenue --group-by product__category_name --order -item_revenue --limit 5   # order lines (D113)
uv run mf query --metrics item_revenue --group-by seller --order -item_revenue --limit 5                   # an entity as group by: seller id
uv run mf query --metrics paid_amount --group-by payment__payment_type                                     # payments
uv run mf validate-configs                                                  # every metric queried on the warehouse
DBT_TARGET=prod uv run dbt parse && DBT_TARGET=prod uv run mf query --metrics orders   # BigQuery prod
```

`mf` has no `--target` flag: `profiles.yml` takes the default target from `DBT_TARGET`.

## MCP server over the semantic layer

Needs built marts on DuckDB and a manifest parsed on target `dev`:

```bash
cd transform && uv run dbt parse && cd ..
claude mcp add olist-metrics --scope local -- uv run --directory "$(pwd)" python -m metrics_mcp.server
```

Any MCP client can start the same command over stdio. The tools are `list_metrics`, `list_dimensions`, `dimension_values`, `query_metrics` and `explain_change` (a metric's change between two periods split by dimension members, D110; `revenue` also by product category, seller state or `seller` through `item_revenue`, D113). The first call takes about 10 s (MetricFlow's imports). The connection is read-only (dbt target `mcp`), but DuckDB still refuses to open the file while `dbt build` holds it for writing.

```bash
uv run pytest metrics_mcp                                       # the server through a real client; needs built marts
uv run python -m metrics_mcp.eval.evaluate --model haiku --out metrics_mcp/eval/results/haiku.json
uv run python -m metrics_mcp.eval.evaluate --model haiku --out /tmp/one.json --only revenue_sp_2018
```

The evaluation sends each question in [`metrics_mcp/eval/questions.yml`](../metrics_mcp/eval/questions.yml) to a fresh headless Claude Code limited to these tools. It uses the subscription limit, about 13,000 tokens and 30 s a question, so it runs by hand and not in CI. The summary also reports `schema_valid` of `tool_replies` (every tool answer checked against `metrics_mcp/schemas.py`).

## Why a metric moved

`explain_change` and the run email's driver block share `alerting/metric_drivers.py`. To run the email check by hand on a built warehouse (prints one JSON line; `--month` picks the later month, default the month of the newest order):

```bash
cd transform && uv run dbt parse && cd ..
uv run python -m alerting.metric_drivers --target mcp --month 2017-11 2>/dev/null
```

Settings in the Airflow DAGs: Variables `olist_metric_drift_threshold` and `olist_metric_drift_min_orders` (airflow/README.md).

## Observability report (Elementary)

Every `dbt build` records its run and test results in the `elementary` schema (on-run-end hooks); the anomaly and
schema-change tests run with the other tests. The report is rendered by Elementary's CLI, `edr`, which is not in
`uv.lock` (it would downgrade `networkx`), so it runs in its own `uvx` environment pinned to the project's dbt versions:

```bash
cd transform
mkdir -p ../data/elementary
# edr runs its own dbt project from its install folder: the DuckDB path must be absolute
DBT_DUCKDB_PATH="$(cd ../data && pwd)/olist.duckdb" \
  uvx --python 3.12 --from "elementary-data[duckdb]==0.26.1" \
    --with dbt-core==1.12.7 --with dbt-duckdb==1.11.1 --with duckdb==1.5.6 \
  edr report --profiles-dir . --file-path ../data/elementary/index.html
```

- BigQuery prod: `--from "elementary-data[bigquery]==0.26.1" --with dbt-core==1.12.7 --with dbt-bigquery==1.12.1`
  and `--profile-target prod` (CD publishes this one at `/elementary/` on GitHub Pages).
- Windows: `edr`'s internal dbt project is deep inside uv's cache and passes the 260-character path limit
  (`No such file or directory: 'dbt_packages\...'`); point uv at a short cache, e.g. `UV_CACHE_DIR=C:/uvc`.
- The anomaly tests' clock is the last order in the data (var `custom_run_started_at`, env `OLIST_AS_OF`), not
  today: try `OLIST_AS_OF=2017-11-30T23:59:59 uv run dbt test --select test_name:volume_anomalies` to see
  Black Friday 2017 flagged.

## Project evaluator

dbt_project_evaluator is off in normal runs (its ~50 nodes stay out of builds and Airflow); CI turns it on:

```bash
cd transform
DBT_PROJECT_EVALUATOR=true uv run dbt build --select package:dbt_project_evaluator dbt_project_evaluator_exceptions
```

## dbt v2 parse check

dbt-core installs the v2 engine (dbt-oss) as `dbt-core-experimental-parser`; CI parses the project with it on
every PR, as a warning only ([D83](DECISIONS.md)). Same check locally:

```bash
cd transform
uv run dbt parse --use-v2-parser --target-path target-v2
../.venv/Scripts/dbt-core-experimental-parser build --exclude dim_customer_rfm   # the v2 engine itself (Windows path)
```

On Windows set `PYTHONUTF8=1`: dbt-core reads the v2 manifest with the console code page otherwise and fails.
The second line runs dbt-oss directly; point `DBT_DUCKDB_PATH` at a copy named `olist.duckdb` (the file name is the
catalog name), not at `data/olist.duckdb`.

## Holidays feed (REST)

`dim_date.is_holiday` comes from the first external REST source: Brazilian national holidays from BrasilAPI,
Nager.Date as fallback (D126). The ingest (`ingestion/pipeline.py`, so the Airflow task `dlt_ingest`, the CI ingest
and the prod deploy alike) loads the years `raw.holidays` lacks, 2016 up to next year; a normal run makes no request.

```powershell
uv run python ingestion/pipeline.py          # loads missing years, holidays_loaded in the status line
uv run python -c "import sys; sys.path.insert(0, 'ingestion'); import holidays_feed as f; print(f.fetch_year(2018)[:2])"   # try the feed
```

If the feed is down the ingest fails with `no holidays for <year>: brasilapi: ...; nager: ...` and `raw.holidays` is
left as it was; the next run tries again. The dbt test `assert_holidays_cover_every_year` fails when a year is
missing in raw. A bad year is fixed by deleting its rows from `raw.holidays` (`holiday_year = '2018'`) and rerunning
the ingest.

## Weather feed (REST)

`fct_order_weather` comes from the second REST source: daily weather per state from Open-Meteo's archive API (D127).
The ingest loads the days `raw.weather_daily` lacks (first purchase up to 210 days after the last one); a normal run
makes no request. One request carries the 27 state capitals and at most a year; the loader waits when the minute's
budget (`X-RateLimit-Remaining`) is smaller than the next request.

```powershell
uv run python ingestion/pipeline.py          # weather_loaded in the status line
```

If the feed is down or answers wrongly the ingest fails with `weather <from>..<to>: ...` and `raw.weather_daily` is left
as it was. `assert_weather_covers_every_order_day` fails when a state-day is missing. A bad day is fixed by deleting
its rows (`weather_date = '2018-07-01'`) and rerunning the ingest.

## Exchange rate feed (REST)

`fct_order_fx` and `fct_fx_rates_daily` come from the third REST source: BRL per USD from Banco Central do Brasil (PTAX),
Frankfurter (ECB) as fallback (D128). Unlike holidays and weather it changes every day: each ingest asks for the last 7
loaded days and everything after, and writes only new or changed rates.

```powershell
uv run python ingestion/pipeline.py          # fx_loaded in the status line (0 = nothing new)
```

If both sources are down or answer wrongly the ingest fails with `no rates for <from>..<to>: bcb-ptax: ...; frankfurter: ...`
and `raw.fx_rates_daily` is left as it was. `assert_fx_covers_every_order` fails when an order has no rate; the source
freshness check warns when the newest rate is older than 6 days. A bad rate is fixed by deleting its row
(`rate_date = '2018-07-02'`) and rerunning the ingest. A new source table must exist in prod `raw` before the PR (#353):
`uv run python ingestion/pipeline.py --destination bigquery` (owner runs it).

## Review labels

Labels (sentiment, topic, English translation) are CSV batches in `ingestion/review_labels/labels/`, made by
following [guidelines.md](../ingestion/review_labels/guidelines.md) (D92). The pipeline loads them into
`raw.review_labels` whenever the files change; `dbt build` makes `fct_review_topics`.

Before that load, every ingest labels reviews that have none: a repeated text gets its label copied (free), a new
text goes to the Claude API only if `ANTHROPIC_API_KEY` is set (at most `OLIST_LABEL_MAX_TEXTS`, default 500, per
run). Without the key it prints how many texts are open and carries on. Commit the new batch file to keep it.

```bash
python ingestion/review_labels/labels.py validate          # every batch: header, allowed values, one label per review id
# Claude API for texts without a label (Claude Haiku 5.5, Message Batches; reads raw.order_reviews from DuckDB)
uv run python ingestion/review_labels/classify_api.py --dry-run          # how many, estimated cost; no call
ANTHROPIC_API_KEY=... uv run python ingestion/review_labels/classify_api.py --max-texts 500
uv run python ingestion/pipeline.py                         # loads the new batch (labels_loaded in the status line)
```

The backfill ran as a scheduled Claude Code cloud routine on branch `data/review-labels` (unlabelled texts in
`ingestion/review_labels/queue/`, instructions in [ROUTINE.md](../ingestion/review_labels/ROUTINE.md)); by hand in
a session:

```bash
python ingestion/review_labels/labels.py status                             # labelled / still open
python ingestion/review_labels/labels.py next --limit 100 --out ingestion/review_labels/work/next.jsonl
# label every line into work/labels.jsonl: {"key", "sentiment", "topic", "translation_en"}
python ingestion/review_labels/labels.py write ingestion/review_labels/work/labels.jsonl --labeled-by <who>
python ingestion/review_labels/labels.py export-queue                       # rebuild the queue from data/olist.duckdb
```

## Dashboard

```bash
uv run streamlit run dashboard/app.py                                   # DuckDB: data/olist.duckdb
DASHBOARD_BACKEND=bigquery uv run streamlit run dashboard/app.py        # BigQuery prod marts (ADC key)
DASHBOARD_BACKEND=bigquery MARTS_DATASET=airflow_marts uv run streamlit run dashboard/app.py  # Airflow-fed marts
uv run pytest dashboard                                                 # pages render, KPIs = metrics, SQL = agreement
uv run python dashboard/static_site/export_site.py _site/dashboard      # static page + Parquet, from the DuckDB marts (D102)
uv run python dashboard/static_site/export_run_time.py _site/dashboard  # adds its "Run time trend" section (D150)
uv run python -m http.server -d _site 8000                              # open http://localhost:8000/dashboard/ (needs internet: the engine loads from CDNs)
```

Deployed on Streamlit Community Cloud from `main` (entrypoint `dashboard/app.py`; it installs the slim
`dashboard/requirements.txt`, not the dbt/dlt project). Access is service account `dashboard-reader`:
*BigQuery Job User* on the project + *BigQuery Data Viewer* on datasets `marts` and `airflow_marts` only
(granted in [`infra/iam.tf`](../infra/iam.tf)).
App secrets:

```toml
DASHBOARD_BACKEND = "bigquery"
MARTS_DATASET = "airflow_marts"   # default "marts" (prod)
# COSTS_DATASET = "marts"         # cost page (BigQuery only): where fct_dbt_job_costs lives, default prod "marts"
# ML_DATASET = "marts"            # BigQuery ML page: where the ML marts live (D96), default prod "marts"

[gcp_service_account]   # fields of the service account's JSON key
type = "service_account"
project_id = "..."
# ...
```

Settings are read once, when the app process starts: after editing the secrets, **Reboot app** in the
Streamlit Cloud workspace (saving them alone keeps the old values).

## BigQuery

Needs a GCP project with billing and a service account with *BigQuery Data Editor* + *BigQuery Job User*
(+ *BigQuery Read Session User* for `datacontract test` on BigQuery). This project's datasets, service accounts,
grants, budget and quota are Terraform in [`infra/`](../infra/README.md) (`terraform plan` / `apply` with your own
Google account; for another project set `project_id`). GitHub Actions authenticates without keys (Workload Identity
Federation, `infra/wif.tf`); keys for local runs, Airflow and Streamlit are made in the console.

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json   # Application Default Credentials
export GCP_PROJECT_ID=<your-project>
uv run python ingestion/pipeline.py --destination bigquery
cd transform && uv run dbt build --target prod
```

### Cost per dbt node

Every query dbt sends to BigQuery carries job labels (`dbt_target`, `dbt_resource_type`, `dbt_package`, `dbt_node`;
`macros/query_comment.sql`). The prod deploy builds `fct_dbt_job_costs` from the project's job history after the
main build (D71); the dashboard's cost page reads it. The models are enabled only for target `prod`: reading
`INFORMATION_SCHEMA.JOBS_BY_PROJECT` needs `bigquery.jobs.listAll`, which `dbt-runner` holds through the custom role
`jobHistoryViewer` (`infra/job_history.tf`) and the project owner holds anyway. To try it as the owner in throwaway
datasets:

```bash
unset GOOGLE_APPLICATION_CREDENTIALS          # your own account (ADC), not a service account key
export DBT_CI_SCHEMA=ci_cost_check            # datasets ci_cost_check_staging / _marts
cd transform && uv run dbt build --target ci --select +fct_dbt_job_costs --vars '{job_costs: true}'
cd .. && DASHBOARD_BACKEND=bigquery COSTS_DATASET=ci_cost_check_marts uv run streamlit run dashboard/app.py
cd transform && uv run dbt run-operation drop_isolated_datasets --target ci   # drop them afterwards
```

The model ignores `--full-refresh` (its rows outlive the 180 days of job history); drop the table to rebuild it.

### Quota guard in the PR cost comment

The PR comment "BigQuery cost of this PR's CI build" (`.github/scripts/ci_cost.py`, D124) also reports the quota day:
the bytes billed by all jobs of the project since midnight Pacific time (08:00 UTC in winter, 07:00 in summer) against
`QueryUsagePerDay` (34,952 MiB, `infra/cost.tf`), and the total after a merge, at the cost of the last prod deploy.
The comment carries a warning when that total is **15 GiB or more**, about half of the limit: the billed sum
undercounts what the quota counts (D120), so a full build or a deploy should start below it. Above the threshold,
merge after the reset. The comment is advisory: nothing blocks a merge or the deploy. Reading all jobs needs
`bigquery.jobs.listAll` for `olist-ci` (`infra/job_history.tf`); until that is applied the comment says the quota is
not readable. The same sum by hand:

```sql
select round(sum(total_bytes_billed) / pow(1024, 3), 2) as gib_billed
from `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
where creation_time >= timestamp(date(current_timestamp(), 'America/Los_Angeles'), 'America/Los_Angeles')
  and parent_job_id is null;
```

### PR column impact

What slim CI posts on a PR (D101). Local: compile what the branch changes against the last prod deploy's manifest,
then read both manifests. No warehouse data: `dbt compile` only needs BigQuery metadata for the deferral.

```bash
run_id=$(gh api "repos/ShuCiG/olist-analytics-dbt/actions/artifacts?name=prod-manifest" \
  --jq '[.artifacts[] | select(.workflow_run.head_branch == "main")][0].workflow_run.id')
gh run download "$run_id" --name prod-manifest --dir prod-state
(cd transform && DBT_CI_SCHEMA=ci_impact_local uv run dbt compile --target ci --select state:modified+ \
  --exclude package:elementary --defer --state ../prod-state)
uv run python -m lineage.impact prod-state/manifest.json transform/target/manifest.json column-impact.md
```

### PR data diff

What slim CI posts on a PR (D73), run locally as `olist-ci`: build the changed models into throwaway datasets
deferred to the last prod deploy's manifest, compare the marts that built with prod, drop the datasets.

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/olist-ci.json DBT_CI_SCHEMA=ci_diff_check
run_id=$(gh api "repos/ShuCiG/olist-analytics-dbt/actions/artifacts?name=prod-manifest" \n  --jq '[.artifacts[] | select(.workflow_run.head_branch == "main")][0].workflow_run.id')
gh run download "$run_id" --name prod-manifest --dir prod-state
cd transform && uv run dbt run --target ci --select package:elementary \
  --exclude dbt_columns+ dbt_exposures+ dbt_groups+ dbt_metrics+ dbt_models+ dbt_seeds+ dbt_snapshots+ dbt_sources+ dbt_tests+
uv run dbt build --target ci --select state:modified+ --exclude package:elementary --defer --state ../prod-state
cd .. && uv run python .github/scripts/data_diff.py prod-state/manifest.json data-diff.md   # Markdown of the comment
cd transform && uv run dbt run-operation drop_isolated_datasets --target ci
```

The macro behind it (`dbt run-operation data_diff`, `macros/data_diff.sql`) also runs on DuckDB, e.g. against a
hand-edited copy of a mart in another schema.

## Disaster recovery (BigQuery)

What to do when prod data is lost (D120). Order of preference: time travel (nothing lost up to the moment
before the loss), then a rebuild from what is in git and the dump. The person datasets keep 48 h of time travel
(`infra/datasets.tf`, D105); after that only a rebuild is left. Recovery is run as the owner; `<ds>` is the
dataset (`raw`, `marts`, `airflow_raw`, ...).

| Lost | Restore | Data lost (RPO) |
|---|---|---|
| A dataset | undelete (below) | none within 48 h |
| One table | `bq cp '<ds>.<table>@<epoch_ms>' <ds>.<table>` | changes after `<epoch_ms>` |
| Raw, past 48 h | reload from the dump (below) | none from the dump; generated months come out the same (seeded) |
| dlt state (`_dlt_pipeline_state`) | restore the table, as above | none |
| dbt state (the `prod-manifest` artifact) | a manual deploy | none |
| A mart or any derived dataset | undelete (0.7 s), or rebuild: `dbt build --select path:models/marts` (2 min), or a manual deploy | none (derived from raw) |

```bash
P=olist-analytics-dbt-472315
# a deleted dataset, within its time travel window (a restored dataset cannot be deleted again for 7 days)
curl -X POST -H "Authorization: Bearer $(gcloud auth print-access-token)" -H "Content-Type: application/json" \
  -d '{}' "https://bigquery.googleapis.com/bigquery/v2/projects/$P/datasets/<ds>:undelete"
# a dropped table: pick a moment before the drop (epoch ms)
bq cp "$P:<ds>.<table>@$(( ($(date +%s) - 600) * 1000 ))" "$P:<ds>.<table>"
```

**After any restore or reload of raw** (the dataset, a table, a reload): the restored rows may be older than a
deletion request (D105), and a lost `deletion_log` makes every request pending, so the people come back.

```bash
cd transform
uv run dbt run-operation apply_deletion_requests --target prod
uv run dbt build --target prod --select source:olist+ --exclude config.materialized:bqml_model
uv run dbt run-operation check_deletion_requests --target prod   # must end "none of the people"
```

If the check lists rows although apply said `DELETIONS_APPLIED=0` (the log says applied, an interrupted load left
orders of a deleted customer): delete the log row (`delete from <raw>.deletion_log where true`) and run apply again.

**Reload raw from the dump** (`raw` gone, no time travel left): the loader starts from the first month, with the
dlt state restored from the destination or, when that is gone too, from scratch.

```bash
uv run python ingestion/pipeline.py --destination bigquery          # all months; ~1 min on the full dump
gh workflow run ci-cd.yml --ref main                                # applies requests, builds prod in full, checks
```

**A lost dlt state table** while the rest of raw is there: the next load fails with `Not found: Table
..._dlt_pipeline_state` and leaves a half-loaded package in the runner's dlt directory. Restore the table (above),
delete the local pipeline directory (`~/.dlt/pipelines/olist_bigquery`), and load again.

**Lost dbt state**: the manifest artifact lives 90 days and is uploaded by every successful prod build. Without
it, deploys and slim CI build in full ("no prod manifest", `ci-cd.yml`); the `deletion request (BigQuery)` PR job
downloads it without a fallback and fails, so run `gh workflow run ci-cd.yml --ref main` first: a manual run
builds in full and uploads a new manifest.

The Airflow BigQuery datasets (`airflow_*`) follow the same steps; their feed restarts from the first month of the
dump and catches up one month an hour.

## Databricks

Free Edition works (no cloud account, no card). Create a catalog `olist` (`CREATE CATALOG olist` in the SQL editor)
and a personal access token, then set:

```bash
export DATABRICKS_HOST=dbc-xxxxxxxx-xxxx.cloud.databricks.com   # SQL warehouse → Connection details
export DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/xxxxxxxxxxxxxxxx
export DATABRICKS_TOKEN=...                                       # Settings → Developer → Access tokens
uv run python ingestion/pipeline.py --destination databricks
cd transform && uv run dbt run --target databricks --select package:elementary
uv run dbt build --target databricks --exclude package:elementary
```

The scheduled CI (`.github/workflows/databricks.yml`, target `databricks_ci`) runs as a service principal with
`DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET` instead of a token; setup in D58. Free Edition blocks the workspace about four days after the last sign-in to its UI
(`denyReason: INACTIVE`); runs and queries by the service principal or a token don't count (D109). To keep the Monday
run green, sign in to the workspace in the three days before it; after a failure email naming the block, sign in and
rerun the workflow. It also tests both data
contracts against server `databricks-ci` (D64). To run that check on your own load, point the server's variables at it
(datacontract-cli takes the warehouse and credentials from its own `DATACONTRACT_DATABRICKS_*` variables):

```bash
export DATACONTRACT_DATABRICKS_HTTP_PATH=$DATABRICKS_HTTP_PATH DATACONTRACT_DATABRICKS_TOKEN=$DATABRICKS_TOKEN
export DBT_RAW_SCHEMA=ci_dbx_local_raw DBT_CI_SCHEMA=ci_dbx_local     # schemas in catalog olist_ci
uv run datacontract ci data-product/contracts/olist-raw.odcs.yaml --server databricks-ci
uv run datacontract ci data-product/contracts/olist-marts.odcs.yaml --server databricks-ci
```

## Snowflake

The trial account this section was written for ended on 2026-11-29 and was retired (D139); the commands below need a
new (paid) account. A trial works for 30 days (no external access: see D85). Set up the account with Terraform once
([infra/snowflake/README.md](../infra/snowflake/README.md): key pairs, `bootstrap.sql`, `terraform apply`), then as
service user `OLIST_SVC`:

```bash
export SNOWFLAKE_ACCOUNT=<org>-<account>                           # SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME()
export SNOWFLAKE_PRIVATE_KEY_PATH=~/.snowflake/keys/olist_svc.p8   # dbt on Windows: a Windows path
uv run python ingestion/pipeline.py --destination snowflake
cd transform && uv run dbt run --target snowflake --select package:elementary
uv run dbt build --target snowflake --exclude package:elementary && cd ..
```

dbt Projects on Snowflake and the task graph (same variables; Snowflake CLI comes pinned through `uvx`):

```bash
uv run python snowflake/deploy.py      # upload transform/ + packages as OLIST.DBT_PROJECTS.OLIST, apply tasks.sql
```

```sql
EXECUTE DBT PROJECT OLIST.DBT_PROJECTS.OLIST ARGS = 'build --exclude package:elementary';  -- one run, target native
EXECUTE TASK OLIST.DBT_PROJECTS.DBT_ELEMENTARY;                                         -- the whole graph now
SELECT SYSTEM$GET_DBT_LOG('<query id>');                                                -- log of a failed run
ALTER TASK OLIST.DBT_PROJECTS.DBT_ELEMENTARY SUSPEND;                                   -- stop the daily schedule
```

The CI workflow (`.github/workflows/snowflake.yml`, target `snowflake_ci`) needs environment `snowflake-ci` with
variable `SNOWFLAKE_ACCOUNT` and secret `SNOWFLAKE_PRIVATE_KEY` (the PEM text of `olist_svc.p8`); without the
secret it skips. Since the trial ended (D139) it has no weekly dispatch and the secret is deleted, so it only skips
when started by hand. To use a new account again: new keys, `terraform apply` in `infra/snowflake` (its state still
lists the trial's objects: `terraform state rm` them first), the secret, and a Scheduler job in `infra/scheduler.tf`.

## Engines comparison (re-measure)

The README table "Same project, four engines" (D91): one commit, each engine's existing `raw`, `ci_eng_*` schemas.
Use a profiles directory outside the repo with copies of `dev` (path to a copy of `data/olist.duckdb`), `ci`,
`databricks` and `snowflake_ci` from `transform/profiles.yml`, each with `threads: 4` and schema / dataset `ci_eng`
(Databricks: keep the token, catalog `olist`). Name them `ci_duckdb`, `ci`, `databricks_ci`, `snowflake_ci`: the
drop macro accepts only these target names for `ci_*` schemas.

```bash
cd transform
P=/path/to/eng-profiles                     # profiles.yml as above
for t in ci_duckdb ci databricks_ci snowflake_ci; do
  uv run dbt run --profiles-dir $P --target $t -s package:elementary -q        # not timed
  date -u +%FT%TZ; time uv run dbt build --profiles-dir $P --target $t --exclude package:elementary
  cp target/run_results.json $P/$t.run_results.json                           # elapsed_time, per-node times
  [ $t = ci_duckdb ] || uv run dbt run-operation drop_isolated_datasets --profiles-dir $P --target $t
done
```

Databricks Free Edition: log in to the workspace first if it was idle for a while; an unused workspace refuses even to
start its warehouse (`denyReason: INACTIVE`, D91). The Python model leaves a notebook folder
`/Users/<you>/dbt_python_models/olist/ci_eng_marts`: delete it in the workspace browser.

Cost of each build, by its UTC time window:

- BigQuery: `select count(*), sum(total_bytes_billed) from region-eu.INFORMATION_SCHEMA.JOBS_BY_USER where
  creation_time between <start> and <end> and job_type = 'QUERY'`.
- Snowflake (as `ACCOUNTADMIN`; `ACCOUNT_USAGE` lags up to ~3 h): warehouse up / down times from
  `snowflake.account_usage.warehouse_events_history`, credits per hour from `warehouse_metering_history`, per query
  from `query_attribution_history`. X-Small Gen2 = 1.35 credits/h.
- Databricks: `select usage_start_time, sku_name, usage_quantity from system.billing.usage where usage_date = <day>`
  (hourly rows, a few hours late). Free Edition bills nothing.

## Airflow

```bash
docker compose -f airflow/docker-compose.yml up -d --build      # UI: http://localhost:8080, Mailpit: :8025, Marquez: :3000, Jaeger: :16686
docker compose -f airflow/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger olist_elt_duckdb --conf '{"until": "2017-06"}'   # catch up to a month at once
```

Or run a published image instead of building: `OLIST_AIRFLOW_IMAGE=ghcr.io/shucig/olist-airflow:<sha>` in
`airflow/.env`. BigQuery key, DAG params, alert settings, lineage in Marquez, reset and re-running a failed month:
[airflow/README.md](../airflow/README.md).

## Traces and logs

Each DAG run is one trace in Jaeger (http://localhost:16686, service `olist-pipeline`, operation `pipeline_run`): stage spans
`load`, `transform`, `tests`, `publish` and a span per dbt model and test. The trace id is in every JSON log line of the run
(`trace_id`) and is derived from `<dag_id>__<run_id>`. Jaeger keeps traces in memory only; `OTEL_EXPORTER_OTLP_ENDPOINT=` (empty,
in `airflow/.env`) switches the export off. Outside Airflow:

```bash
export OLIST_RUN_KEY=my-run OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318    # or OLIST_TRACE_FILE=trace.jsonl
uv run python ingestion/pipeline.py                                              # stage load
(cd transform && uv run dbt build --exclude package:elementary)
uv run python -m observability.cli dbt-trace --run-results transform/target/run_results.json --manifest transform/target/manifest.json
```

## Development hooks

```bash
uv run pre-commit install   # pre-commit: whitespace / YAML / secrets checks, no commits to main,
                            # sqlfluff on changed SQL, ruff + the tests of the changed files,
                            # project evaluator when the dbt graph changes (seconds to ~2 min)
                            # pre-push: ci-local, every CI check that needs no cloud (12-25 min
                            # the first time on a tree, seconds when the tree already passed)
uv run python .github/scripts/ci_local.py --list         # the checks and the CI steps they mirror
uv run python .github/scripts/ci_local.py                # all of them, as the pre-push hook does
uv run python .github/scripts/ci_local.py --only evaluator sqlfluff
uv run python .github/scripts/ci_local.py --no-cache     # run everything, ignore remembered passes
```

A commit runs `ruff` on the staged files and `.github/scripts/changed_tests.py`, which maps a changed
`x.py` to `tests/test_x.py` (a changed test file runs itself; `test_pipeline.py` and files without a
matching test wait for the push). `pyright` and the full `pytest` run once, at push. A check that
passed is remembered in `<git dir>/ci-local-cache/` under a key made of its command, a hash of the
working tree (tracked and untracked files, ignored ones left out), and the uv / Python (/ `terraform`)
versions; the same tree pushed again prints `cached ... (passed on this tree)` and takes seconds. Any
edit, a new lock file or a new tool version is a new key; a failed or skipped check is not remembered.
`dashboard-consumer` and `new-sources` read state outside the tree and always run.

`ci_local.py` runs the CI commands as `ci-cd.yml` writes them (a test fails when one changes in the
workflow only): sqlfluff, pyright, pytest, the audit-report and contract-versioning checks, the data
product tests, the project evaluator, `terraform fmt` and the dashboard's consumer-agreement test
(`dashboard/tests/test_consumer.py`). Five lanes run in parallel, and the first failure prints its
output with the CI job it stands for. The dashboard test reads the marts in `data/olist.duckdb`
(or `DBT_DUCKDB_PATH`) and is skipped with a message when they are not built; after a model change,
rebuild them (`cd transform && uv run dbt build -s marts`) before pushing. Builds on a warehouse,
the rest of the dashboard suite, the MCP server tests, the Airflow image and
`terraform validate` / `test` stay CI-only. Two guards have no CI step (#353): `new-sources` fails the push
when a source table added in a `sources.yml` is missing in prod `raw` (PR CI reads it there; the message gives the
one-off load, which the owner runs; without Google credentials it only warns), and `fault-control` runs the clean
month of the fault injection suite (~6 min, only when `transform/`, `ingestion/` or `fault_injection/` changed).
The other fault injection scenarios stay CI-only (`uv run pytest fault_injection`, ~14 min). Skip a hook on purpose only:
`git commit --no-verify`, `git push --no-verify`.

How a change goes: an issue (Task or Bug form) → a branch per issue → a PR whose description has `Closes #N`.
New issues and PRs land on the [roadmap board](https://github.com/users/ShuCiG/projects/2) by themselves; merging
the PR closes the issue and moves both to Done.

## Security review (`/audit`)

In Claude Code, run `/audit`: four agents review the repo (D39) and write their reports to `.audit/<date>/`
(`thief.md`, `vandal.md`, `mayor.md`, `chief.md`). The folder stays local: gitignored, blocked by a
pre-commit hook and by CI. Helpers, also usable on their own:

```bash
uv run python .claude/skills/audit/audit_tools.py check                 # .audit/ ignored and untracked
uv run python .claude/skills/audit/audit_tools.py prepare .audit/<dir>  # context pack for the agents
uv run python .claude/skills/audit/audit_tools.py redact .audit/<dir>   # mask secrets in the reports
```

## BigQuery sharing listing

The prod marts are a private Analytics Hub listing (D122, `infra/analytics_hub.tf`). Grant access: add the subscriber to
`listing_subscribers` in `infra/terraform.tfvars` (`["user:x@example.com"]`), `terraform plan`, then apply (prod change).
The subscriber opens BigQuery > Sharing (Analytics Hub) > the exchange *Olist commerce analytics* > the listing >
*Add dataset to project*, picks a dataset name, and queries `<project>.<linked_dataset>.fct_orders`. Person columns
(`customer_unique_id`, customer address) answer "access denied" unless they hold Fine-Grained Reader on the policy tags;
`customer_key` is the column to count people on. Remove access: drop the member, apply; existing linked datasets stop
working.

## Terraform drift alert

`.github/workflows/drift.yml` plans `infra/` against live GCP daily (D60). A failure email titled
*Terraform drift* means one of:

- **Drift** — someone changed a managed resource in the console (an IAM grant, a dataset setting, the budget,
  the quota). The email lists the resources; the run's job summary has the full plan. Either undo the change in
  the console, or, if it should stay, put it into `infra/` through a PR and `terraform apply`.
- **Unapplied code** — an `infra/` change was merged but not applied. Run `terraform plan` / `apply` locally
  (`infra/README.md`).
- **Error** (no resource list) — usually permissions or auth: the plan account `terraform-plan` lacks a viewer role
  for a newly managed resource type (add it in `infra/drift.tf`), or the environment secret `BILLING_ACCOUNT` is
  missing.

Grants added next to Terraform's don't show in a plan (additive `*_iam_member`), so the second job,
**IAM outside Terraform** (D62), compares the live IAM with the state and `infra/iam_allowlist.yaml`. Its lines:

- `binding  <scope>  <role>  <member>` — a grant nobody declared. If it was a mistake or unknown, remove it in the
  console (IAM page, dataset sharing, bucket permissions). If it should stay: as a Terraform grant in `infra/iam.tf`
  (preferred), or, when Terraform can't own it, as an allowlist entry with a `why`.
- `service account not in Terraform` — an account made in the console: delete it, or add it to
  `infra/service_accounts.tf`.
- `labels on dataset/<id>` — remove the label, or manage labels in `infra/datasets.tf`.

User emails show masked (`user:s***@example.com`, the log is public); the console shows the full one.

The third job, **Service account keys** (D63), lists the user-managed keys of every service account:

- `key older than 90 days  <account>  <key id>  <age>` — rotate it (below).
- `key on an account that should have none  <account>  <key id>` — a key nobody declared: delete it, or, if the
  account really needs one, add it to `infra/sa_keys.yaml` with where it is used.

The fourth job, **Weekly engine runs** (D95), fails when `databricks.yml` has no successful run on
main within 7.5 days: the Monday dispatch didn't happen (see *Weekly runs* below). A run that started and failed sends
its own email.

Run it on demand: `gh workflow run drift.yml` (main only). Once fixed, the next run is green.

## Weekly runs (Cloud Scheduler)

`databricks.yml` has no GitHub `schedule` (D95). Cloud Scheduler job `weekly-databricks`
(Mondays 06:17 UTC) starts the Cloud Workflows workflow `github-dispatch`
(region `europe-west1`, `infra/scheduler.tf`), which calls GitHub's `workflow_dispatch` API with a token from
Secret Manager. Terraform makes the secret `github-dispatch-token` empty; the token goes in by hand, so its value never
sits in the Terraform state.

**Token (once, then on expiry):**

1. https://github.com/settings/personal-access-tokens/new: name `olist-github-dispatch`, expiration up to a year,
   resource owner `ShuCiG`, *Only select repositories* → `olist-analytics-dbt`, *Repository permissions* →
   **Actions: Read and write** (nothing else). Generate, copy.
2. Store it as a new version (the workflow reads `latest`). In Windows PowerShell, with the token copied to the
   clipboard, check its shape first (a fine-grained token is 93 characters and starts with `github_pat_`):

   ```powershell
   $p = (Get-Clipboard | Out-String).Trim()
   "length=$($p.Length) github_pat=$($p.StartsWith('github_pat_'))"
   $f = New-TemporaryFile
   [IO.File]::WriteAllText($f, $p)
   gcloud secrets versions add github-dispatch-token --data-file="$f" --project=olist-analytics-dbt-472315
   Remove-Item $f; Remove-Variable p
   ```

   Through a file, not a pipe: Windows PowerShell 5.1 appends a line break to a string piped into a native command,
   and GitHub rejects the token with it. Pasting into `Read-Host -AsSecureString` stored a wrong value once (401).
   In bash: `read -rs TOKEN; printf '%s' "$TOKEN" | gcloud secrets versions add github-dispatch-token --data-file=-`.

3. On rotation, disable the old version afterwards: `gcloud secrets versions list github-dispatch-token`, then
   `gcloud secrets versions disable <n> --secret=github-dispatch-token`.

**Check or trigger a dispatch** (a trigger starts a real engine run):

```bash
gcloud scheduler jobs run weekly-databricks --location=europe-west1 --project=olist-analytics-dbt-472315
gcloud workflows executions list github-dispatch --location=europe-west1 --project=olist-analytics-dbt-472315 --limit=5
gh run list -w databricks.yml -L 3
```

The first `terraform apply` can fail with `Workflows service agent does not exist`: the API was enabled seconds
earlier and Google creates its service agent with a delay. Plan and apply again a few minutes later (or create it:
`gcloud beta services identity create --service=workflows.googleapis.com`).

A failed execution (`state: FAILED`) shows GitHub's answer in `gcloud workflows executions describe <id>`:
401 = token expired or revoked (new token, step 2), 404 = token lacks access to the repository, 422 = workflow file
or `workflow_dispatch` trigger missing on main.

## Throwaway datasets (weekly drop)

Drill (`dr*`), scale-test (`scale*`) and leftover CI (`ci_pr_*`) datasets are dropped by `.github/workflows/cleanup.yml` (D137): Mondays 07:23 UTC, or by hand under Actions with `apply` ticked (unticked = list only). The account `dataset-janitor` can delete only datasets with those prefixes (IAM condition, `infra/janitor.tf`); a dataset younger than 8 days (1 day for `ci_pr_*`) or labelled `keep` is left alone.

One-time setup, in PowerShell (the first two steps are the owner's: they change prod):

```powershell
# 1. GitHub environment, main only (the GCP provider also requires main)
gh api -X PUT repos/ShuCiG/olist-analytics-dbt/environments/janitor -F "deployment_branch_policy[protected_branches]=false" -F "deployment_branch_policy[custom_branch_policies]=true"
gh api -X POST repos/ShuCiG/olist-analytics-dbt/environments/janitor/deployment-branch-policies -f name=main
# 2. Terraform: new account, role, conditional grant, federation binding
cd infra; terraform plan -out tfplan; terraform apply tfplan; terraform plan   # ends at "No changes"
```

Then run the workflow once without `apply` (the job summary lists what it would drop) and once with it. To keep a dataset: `ALTER SCHEMA dataset SET OPTIONS (labels = [("keep", "true")])` in the BigQuery console.

## Service account keys

GitHub Actions needs no keys (D57). Three accounts keep a JSON key made in the console, listed in
`infra/sa_keys.yaml`; the drift check fails once one is older than 90 days. Rotation, the same for each:
create a new key, switch the place that uses it, check it works, delete the old key.

```bash
P=olist-analytics-dbt-472315
SA=dbt-runner@$P.iam.gserviceaccount.com          # or dashboard-reader@..., olist-ci@...
gcloud iam service-accounts keys list --iam-account $SA --managed-by=user        # the old key's id
gcloud iam service-accounts keys create ~/.gcp/$P-new.json --iam-account $SA     # keep it outside the repo
# switch (table below) and check, then:
gcloud iam service-accounts keys delete <old key id> --iam-account $SA
```

| Account | Used by | Switch | Check |
|---|---|---|---|
| `dbt-runner` | local Airflow, BigQuery DAG | `GCP_KEY_FILE` in `airflow/.env`, then `docker compose -f airflow/docker-compose.yml up -d` | trigger `olist_elt_bigquery` in the UI |
| `dashboard-reader` | Streamlit Community Cloud | app settings → Secrets: replace the `[gcp_service_account]` fields with the new file's, then **Reboot app** | the app's pages load |
| `olist-ci` | local BigQuery runs and tests | `GOOGLE_APPLICATION_CREDENTIALS` | `cd transform && uv run dbt debug --target ci` |

Delete the old key file too. A key you can't place: disable it first (`keys disable`), wait a day for something to
break, then delete it.

## SCHEMA email (source column changes)

Sent when a load found columns the source didn't have before (D61): from Airflow's `schema_report` task, or from
CD's `notify-schema` job after a prod deploy. The column is already in raw (as text); staging, marts and the
dashboard are unchanged, so nothing is broken. To do:

1. Ask the source owner what the column means and whether it stays.
2. Add it to the input contract, `data-product/contracts/olist-raw.odcs.yaml`.
3. If the business needs it: add it to the staging model (cast, rename) and its `.yml` in a PR, then further up as
   needed.

Each column is reported once: the next load knows it. The sellers snapshot keeps new `sellers` columns too (it
reads the source).

**Removed column** (`... source column removed in <table>`): raw has a column the source file lacks. dlt keeps it and
loads nulls, so staging, marts and the dashboard show nulls for it; `dbt build` stays green unless a NOT NULL test
covers the column. Every load reports it until fixed. To do:

1. Ask the source owner whether it was dropped on purpose.
2. By mistake: the source restores it. Rows loaded meanwhile keep their nulls until a reload
   (`uv run python ingestion/pipeline.py --full-refresh`, plus `--destination` / `--dataset` as for that warehouse).
3. On purpose: remove it from the staging model and its `.yml` and from the input contract in a PR, then reload with
   `--full-refresh` so raw drops the column (until then the email repeats).
