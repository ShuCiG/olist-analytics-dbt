# Olist Analytics — an e-commerce data product on dbt

[![CI/CD](https://github.com/ShuCiG/olist-analytics-dbt/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/ShuCiG/olist-analytics-dbt/actions/workflows/ci-cd.yml)
[![Databricks](https://github.com/ShuCiG/olist-analytics-dbt/actions/workflows/databricks.yml/badge.svg)](https://github.com/ShuCiG/olist-analytics-dbt/actions/workflows/databricks.yml)
[![Terraform drift](https://github.com/ShuCiG/olist-analytics-dbt/actions/workflows/drift.yml/badge.svg)](https://github.com/ShuCiG/olist-analytics-dbt/actions/workflows/drift.yml)
[![dbt docs](https://img.shields.io/badge/dbt_docs-lineage-FF694B?logo=dbt&logoColor=white)](https://shucig.github.io/olist-analytics-dbt/)
[![Data product](https://img.shields.io/badge/data_product-contracts-2F6FDE)](https://shucig.github.io/olist-analytics-dbt/data-product/)
[![Observability](https://img.shields.io/badge/observability-Elementary-6C47FF)](https://shucig.github.io/olist-analytics-dbt/elementary/)
[![Dashboard](https://img.shields.io/badge/dashboard-live-FF4B4B?logo=streamlit&logoColor=white)](https://olist-analytics-dbt.streamlit.app/)
[![Static dashboard](https://img.shields.io/badge/static_dashboard-DuckDB--WASM-FFF000)](https://shucig.github.io/olist-analytics-dbt/dashboard/)

End-to-end analytics engineering on the [Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
(~100k orders, 2016–2018, 8 related tables), run as a **data product**: an owner, data contracts on its input and
output, declared consumers, and CI that enforces all of it. **dlt** loads the data, **dbt Core** models it into a
tested star schema and a semantic layer on **DuckDB** (local), **BigQuery** (prod), **Databricks** (and, on a 30-day trial, **Snowflake**, also inside it as *dbt Projects on Snowflake*), **Airflow + Cosmos** replays
it month by month as a live feed, and a **Streamlit** dashboard reads the result.

| | |
|---|---|
| 📊 **Dashboard** (BigQuery, fed by the Airflow replay) | https://olist-analytics-dbt.streamlit.app/ |
| 📖 **dbt docs** (lineage, columns, tests) | https://shucig.github.io/olist-analytics-dbt/ |
| 📦 **Data product page** (ports, contracts, consumers) | https://shucig.github.io/olist-analytics-dbt/data-product/ |
| 🔭 **Observability report** (test history, anomalies) | https://shucig.github.io/olist-analytics-dbt/elementary/ |
| 🎯 **Data SLOs** (error budget, burn rate, last 28 days) | https://shucig.github.io/olist-analytics-dbt/slo/ |
| ✅ **Data status** (test totals, known warnings, contracts, SLOs in one page) | https://shucig.github.io/olist-analytics-dbt/status/ |

Built with AI pair programming (Claude Code); the architecture, design decisions and code review are mine.
The reasoning behind each choice is in the [decision log](docs/DECISIONS.md).

[![Dashboard: delivery & reviews](docs/images/dashboard-delivery.png)](https://olist-analytics-dbt.streamlit.app/)

## Highlights

- **Data product with enforced contracts.** Descriptor in the Open Data Product Standard (owner, input and output
  ports), an ODCS data contract per port, 708 contract checks on the data in every CI run. The dashboard's usage
  agreement is checked against the SQL it actually sends, and a breaking contract change needs a new major version.
  → [Data product](#data-product)
- **What customers write, labelled by an LLM.** 42k Portuguese review texts get a sentiment, a topic and an English
  translation from Claude, following written guidelines and checked against a hand-labelled gold set. The labels
  are versioned files in the repo with their own input contract, so every engine builds the same mart; new reviews
  get labelled by the ingest through the Claude API ($0 on the static dump). The labels check out against delivery
  dates they never saw: negative reviews about delivery are on late orders 60 % of the time, positive ones 1 %.
  → [Review topics](#review-topics)
- **One codebase, four warehouses.** The same dbt models ran on DuckDB, BigQuery, Databricks and Snowflake (a 30-day
  trial, unused after it, [D139](docs/DECISIONS.md)) with identical mart numbers, through cross-database macros and per-adapter dispatch; one Python model (RFM segments) runs on
  Databricks serverless and DuckDB. On the Snowflake trial the project also ran inside the warehouse (dbt Projects on
  Snowflake), scheduled by a Snowflake task graph that emailed its failures. → [Snowflake](#snowflake-inside-the-warehouse),
  [time and cost per engine](#same-project-four-engines)
- **Team-grade CI/CD.** Every PR: lint, type check, tests, a full build on DuckDB and slim CI on BigQuery
  (`state:modified+ --defer` to prod) in throwaway datasets, with PR comments on what the change does to the marts
  (data diff vs prod) and what it bills. Every merge: prod deploy, docs, Airflow image to GHCR.
  No GCP keys in GitHub (Workload Identity Federation); any failure is emailed. → [CI/CD](#cicd)
- **Live feed with alerts.** Airflow 3 + Astronomer Cosmos replays the dump one month per hour, then goes on with a
  generated month a day, bootstrapped from the dump's own orders and flagged `is_synthetic`; watcher mode and a kept
  dbt partial parse cut a run from ~29 to under 3 minutes; OK / STALE / FAILED / SCHEMA emails explain data-quality findings in business words.
  → [Orchestration](#orchestration-and-alerts)
- **Semantic layer.** 34 business metrics defined once in MetricFlow, queried on either warehouse; a test proves the
  dashboard's KPI tiles equal them. An MCP server lets an agent query them with no way to write SQL or see a person's id: 41 of 41
  evaluation questions right, 0 wrong numbers; alerts and the agent say which states, segments, sellers and product
  categories drove a metric's change. → [Semantic layer](#semantic-layer)
- **Data quality at every layer.** 285 data tests, 15 unit tests, enforced model contracts, 869 Python tests, 22 injected data defects; known
  source defects are surfaced as warn tests, not hidden. → [Quality](#data-quality)
- **Migration parity: legacy T-SQL to Spark.** Four stored procedures on SQL Server 2022 and the same logic in
  PySpark on Delta Lake run on the same raw data, and a runner compares the outputs row by row. A faithful port
  matches; a port that only translates the syntax gets 4,914 payment instalments wrong by a cent and 1,737 orders
  wrong on overdue days. Eight engine differences are documented, one test each. → [T-SQL to Spark](#t-sql-to-spark-migration-parity)
- **Data observability.** Elementary keeps the run and test history and checks volume, freshness, column averages
  and source schemas over time; a simulated clock lets the replayed feed catch Black Friday 2017 as an anomaly.
  → [Observability](#data-observability)
- **Governance.** Domain groups with public / protected / private access, a versioned model with a deprecation
  date, and dbt_project_evaluator as a CI gate. → [Governance](#governance)

<details>
<summary><b>What this project demonstrates</b> (skills list)</summary>

- **Analytics engineering:** dbt Core 1.12, dimensional modeling (star schema, SCD2 snapshot), incremental models
  (merge, partitioning, clustering), seeds, macros and `adapter.dispatch`, a dbt Python model (pandas on Databricks serverless and DuckDB), Jinja, doc blocks (persisted as warehouse table and column comments), exposures
- **Data quality:** dbt data tests and unit tests, custom generic tests, dbt_expectations, model contracts, source
  freshness, data contracts (ODCS, datacontract-cli), sqlfluff
- **Data observability:** Elementary (volume / freshness / column anomaly detection, schema change monitoring, run and
  test history, `edr report`); OpenLineage run and column-level lineage into Marquez
- **Data products and governance:** Open Data Product Standard, data usage agreements, contract versioning and
  breaking-change detection, dbt groups / access / model versions, dbt_project_evaluator, PII classification
- **Semantic layer:** dbt Semantic Layer, MetricFlow (semantic models, simple / ratio metrics, saved queries, time spine)
- **Data engineering:** dlt (incremental loads, state cursor, merge), DuckDB, BigQuery, Databricks (Unity Catalog), PySpark + Delta Lake, SQL Server (T-SQL), ELT, cross-database SQL, legacy-to-Spark parity testing
- **Orchestration:** Apache Airflow 3, Astronomer Cosmos (watcher mode), Docker Compose, backfills, SLA / stale-data alerting
- **DevOps:** GitHub Actions CI/CD, slim CI with state deferral, ephemeral CI datasets, data diff vs prod (audit_helper), column impact from manifests, GHCR images, branch protection,
  pre-commit, pyright, pytest, GitHub Issues + Projects (issue → PR → decision log)
- **Cloud and IaC:** Google Cloud (BigQuery, IAM service accounts with least privilege, custom IAM roles, Workload Identity Federation, budget, quota, per-query byte caps, cost per dbt node from job labels and `INFORMATION_SCHEMA.JOBS`), Terraform
  (import of existing resources, GCS remote state), Streamlit Community Cloud
- **BI:** Streamlit + Altair dashboard on both warehouses

</details>

## Architecture

```mermaid
flowchart LR
    kaggle[(Olist dump<br/>Kaggle CSV)] -->|dlt, monthly chunks| ic{{input contract<br/>olist-raw}}
    ic --> raw
    labels[(review labels<br/>LLM, files in repo)] -->|dlt, when changed| lc{{input contract<br/>review-labels}}
    lc --> raw
    holidays[(national holidays<br/>BrasilAPI REST)] -->|dlt, new years only| hc{{input contract<br/>brasilapi-holidays}}
    hc --> raw
    weather[(daily weather<br/>Open-Meteo REST)] -->|dlt, new days only| wc{{input contract<br/>openmeteo-weather}}
    wc --> raw
    fx[(daily BRL per USD<br/>BCB PTAX REST)] -->|dlt, every run| fc{{input contract<br/>bcb-fx-rates}}
    fc --> raw

    subgraph product[Data product olist-commerce · Product Owner]
        raw[raw<br/>12 tables] --> staging[staging<br/>12 views] --> intermediate[intermediate<br/>8 views] --> marts[marts<br/>star schema]
        marts --> metrics[semantic layer<br/>34 metrics]
        raw --> snap[snapshot<br/>SCD2 sellers] --> marts
    end

    marts --> oc{{output contract<br/>olist-marts}}
    oc --> dash[Streamlit dashboard<br/>usage agreement]
    metrics --> dash
    oc --> docs[dbt docs + product page<br/>GitHub Pages]

    airflow[Airflow + Cosmos<br/>hourly] -. runs .-> product
    ci[GitHub Actions<br/>CI/CD] -. builds + tests .-> product
```

| Layer | Tool |
|---|---|
| Ingestion | [dlt](https://dlthub.com/): Kaggle CSV → DuckDB / BigQuery / Databricks / Snowflake `raw`, order tables in monthly chunks (`merge`, cursor in dlt state) |
| Warehouse | DuckDB (local dev), BigQuery (EU): `prod` (CD), `ci` (per-PR datasets), `airflow` (live feed); Databricks Free Edition: catalog `olist` (local), `olist_ci` (weekly CI); Snowflake (30-day trial, ended, D139) |
| Transformation | dbt Core 1.12, `dbt_utils`, `dbt_expectations`, `dbt_date`, `audit_helper` |
| Data product | ODPS v1.1 descriptor, ODCS v3.1 contracts, `datacontract-cli`, data usage agreements |
| Semantic layer | dbt Semantic Layer / MetricFlow |
| Orchestration | Airflow 3 + Astronomer Cosmos (watcher mode) in Docker Compose; image published to GHCR |
| Lineage | OpenLineage (Airflow provider, Cosmos' dbt events, sqlglot column lineage) → Marquez, local |
| Logs & traces | structlog (JSON), OpenTelemetry spans per stage and per dbt node → Jaeger (Airflow), trace id on the status page |
| Dashboard | Streamlit + Altair on Streamlit Community Cloud, read-only service account, dbt exposure |
| Quality & CI | GitHub Actions, sqlfluff, ruff, pyright (strict on `alerting/`, `data-product/`), pytest, pre-commit, dbt_project_evaluator |
| Environment | uv, Python 3.12 |

## Data product

The project is one data product, [`olist-commerce`](data-product/olist-commerce.odps.yaml), described in the
[Open Data Product Standard](https://bitol-io.github.io/open-data-product-standard/): a Product Owner and support
channel, what it is for and its limits, and its ports. Every port with data is bound to a versioned
[ODCS](https://bitol-io.github.io/open-data-contract-standard/) data contract.

| | Port | Contract / definition | What it says |
|---|---|---|---|
| Input | `olist-raw` | [`olist-raw.odcs.yaml`](data-product/contracts/olist-raw.odcs.yaml) | what the product expects from its source: 8 tables, keys, allowed values, freshness |
| Input | `review-labels` | [`review-labels.odcs.yaml`](data-product/contracts/review-labels.odcs.yaml) | the LLM labels of the review texts: one per review id, allowed sentiments and topics |
| Input | `brasilapi-holidays`, `openmeteo-weather`, `bcb-fx-rates` | [`contracts/`](data-product/contracts/) | the three REST feeds: national holidays, daily weather by state, daily BRL per USD rate |
| Output | `marts` | [`olist-marts.odcs.yaml`](data-product/contracts/olist-marts.odcs.yaml) | what it promises: 12 marts column for column, primary and foreign keys, value and SQL rules, freshness SLA, classification of person-related columns; servers local DuckDB, BigQuery prod, BigQuery live, Databricks CI |
| Output | `marts` (delivery channel) | [`analytics_hub.tf`](infra/analytics_hub.tf) | the same marts as a BigQuery sharing (Analytics Hub) listing: a subscriber links the dataset into their own project, no copy, their queries are billed to them; person columns stay behind policy tags |
| Output | `metrics` | [semantic models](transform/models/marts/_marts__models.yml) | KPI definitions (no ODCS: it describes tables, not metrics) |
| Consumer | dashboard | [`olist-dashboard.yaml`](data-product/consumers/olist-dashboard.yaml) | data usage agreement: purpose, port, pinned contract version, the 64 columns and 13 metrics it relies on |

**dbt is the implementation, the contract is the promise, and CI holds them together:**

- the input contract is tested right after the ingest (a broken source stops the build before dbt), the output
  contract after `dbt build`: `datacontract ci`, 172 + 28 + 22 + 17 + 15 checks on the five inputs and 454 on the marts;
- the output contract equals the public dbt models column for column (names, types, keys), so changing a mart
  without changing its contract fails the PR;
- the dashboard's agreement is verified, not trusted: a test records every SQL query the pages send and resolves
  each column with sqlglot, so the agreement always equals what the dashboard really reads;
- a changed contract must raise its version, and a breaking change (`datacontract breaking`: removed column,
  changed type) a new major version, which fails every consumer agreement pinned to the old one until it's renewed.

The [product page](https://shucig.github.io/olist-analytics-dbt/data-product/) is generated from the same YAML and
links an HTML page per contract. Decisions: [D36, D37](docs/DECISIONS.md).

## Data model

```mermaid
erDiagram
    fct_orders }o--|| dim_customers : customer_unique_id
    fct_orders }o--|| dim_date : purchase_date
    fct_order_items }o--|| fct_orders : order_id
    fct_order_items }o--|| dim_products : product_id
    fct_order_items }o--|| dim_sellers : seller_id
    fct_order_items }o--|| dim_customers : customer_unique_id
    fct_order_items_seller_as_of |o--|| fct_order_items : order_item_sk
    fct_order_items_seller_as_of }o--|| dim_sellers_history : seller_version_id
    fct_order_items }o--|| dim_date : purchase_date
    fct_shipments }o--|| fct_orders : order_id
    fct_shipments }o--|| dim_sellers : seller_id
    fct_review_topics |o--|| fct_orders : order_id
    fct_order_payments }o--|| fct_orders : order_id
    fct_order_weather |o--|| fct_orders : order_id
    fct_order_fx |o--|| fct_orders : order_id
    fct_order_fx }o--|| fct_fx_rates_daily : rate_date_used
```

| Model | Grain | Notes |
|---|---|---|
| `fct_orders` | order | item, payment, delivery and review measures. Accumulating snapshot: one timestamp per milestone (purchase → approval → carrier → delivery → review survey → answer), the lag between each pair and `order_stage`, the furthest reached. Was versioned for one breaking change ([Governance](#governance)) |
| `fct_order_payments` | payment | one row per payment of an order (an order can mix card, boleto and vouchers): payment type, installments, paid value; semantic model `payments` ([D113](docs/DECISIONS.md)) |
| `fct_order_items` | order line | incremental (merge on `_loaded_at`; monthly partitions on BigQuery, liquid clustering on Databricks; on BigQuery the cursor is read first so the run scans only raw partitions loaded since it); reconciles exactly with `fct_orders.order_amount` |
| `dim_customers` | **person** (`customer_unique_id`) | Olist issues a new `customer_id` per order. Location from the latest order; lifetime value (revenue of the person) and repeat flag |
| `dim_products` | product | category translated to English; untranslated ones keep the Portuguese name, missing ones `unknown` |
| `dim_sellers` | seller | zip-prefix centroid coordinates; current state |
| `dim_sellers_history` | seller version | SCD2 from snapshot `snap_sellers`: contiguous `[valid_from, valid_to)` per seller, `is_current`, `is_deleted` |
| `fct_order_items_seller_as_of` | order line | point-in-time join: the seller version current at `purchased_at` (location at the time of the sale) |
| `fct_customer_cohorts` | cohort × month | acquisition cohorts (month of the first order) by month since it, from a calendar spine so months without returns are zero rows: cohort size, people who ordered again, retention, revenue (items + freight, as the KPI) to date and per acquired person (LTV curve); reconciles with `dim_customers` (sizes, lifetime value) and the KPI revenue |
| `fct_shipments` | order × seller | a seller's items in an order: seller (as of the purchase) and customer states, distance between their zip centroids (cross-engine haversine macro, same values on all four engines), delivery days and lateness; the dashboard shows delivery by distance band and the slowest routes ([D93](docs/DECISIONS.md#d93--2026-11-02--seller-to-customer-distance-cross-engine-haversine-fct_shipments)) |
| `fct_review_topics` | order with a labelled review | sentiment, topic and English translation of the review text (LLM labels, [D92](docs/DECISIONS.md#d92--2026-11-02--review-texts-labelled-by-an-llm-topics-and-sentiment-mart)), next to the order's state, main category and delivery outcome |
| `dim_customer_rfm` | person | RFM segments (recency / frequency / monetary scores, 7 named segments); the one **dbt Python model**: pandas, run as a serverless job on Databricks and in-process on DuckDB, disabled on BigQuery (Dataproc cost) ([D81](docs/DECISIONS.md)); same rows on both engines |
| `fct_order_weather` | order | delivery against the weather of the customer's state (its capital, Open-Meteo) on the purchase and delivery days |
| `fct_fx_rates_daily` | day | BRL per USD (Banco Central do Brasil PTAX, ECB as fallback), weekends and bank holidays carry the last rate forward |
| `fct_order_fx` | order | order and paid amounts in USD at the rate of the purchase day |
| `fct_run_duration_daily`, `fct_slo_daily` | day | platform marts from Elementary's run history: `dbt build` wall time and whether it crept above its normal, service level events |
| `dim_date` | day | `dbt_date` calendar, 2016–2019; time spine of the semantic layer |
| `fct_dbt_job_costs` | BigQuery job | platform mart, BigQuery prod only: every job dbt ran, from `INFORMATION_SCHEMA.JOBS` with its node labels ([below](#dashboard)) |
| `fct_sales_forecast`, `fct_repeat_purchase_scores`, `fct_ml_model_metrics` | week × series, person, metric | **BigQuery ML** in dbt, BigQuery only: three models trained by a custom materialization (`bqml_model`), ARIMA_PLUS sales forecast with a 13-week backtest and a repeat-purchase logistic regression; these tables read them with `ML.FORECAST`, `ML.PREDICT`, `ML.EVALUATE` ([D96](docs/DECISIONS.md)) |

Layers: **staging** (12 views, 1:1 with sources: 8 Olist tables, review labels, holidays, weather, exchange rates; types, names; raw is loaded as all strings so casting is visible
and tested), **intermediate** (8 views: pivots, rollups, dedup, the one orders ⨝ customers join), **marts** (tables
with enforced contracts). Cross-database macros (`dbt.type_timestamp()`, `dbt.datediff`, ...), `to_money()` and `to_float()`
via `adapter.dispatch` (`numeric(18, 2)` on DuckDB, Databricks and Snowflake, `NUMERIC` on BigQuery; an 8-byte double everywhere,
where `dbt.type_float()` is 4 bytes on DuckDB and Databricks) keep one codebase for all four engines.

<details>
<summary>Lineage graph of the order core (the full graph, feeds included, is in the <a href="https://shucig.github.io/olist-analytics-dbt/">dbt docs</a>)</summary>

```mermaid
flowchart LR
    classDef stg fill:#e8f1fb,stroke:#4a7ab5
    classDef int fill:#fdf3e1,stroke:#c48a1c
    classDef mart fill:#e6f4ea,stroke:#3a8a4f
    classDef seed fill:#f1e8fb,stroke:#7a4ab5
    classDef snap fill:#f3f3f3,stroke:#777777

    stg_orders[stg_olist__orders]:::stg
    stg_items[stg_olist__order_items]:::stg
    stg_payments[stg_olist__order_payments]:::stg
    stg_reviews[stg_olist__order_reviews]:::stg
    stg_customers[stg_olist__customers]:::stg
    stg_products[stg_olist__products]:::stg
    stg_sellers[stg_olist__sellers]:::stg
    stg_geo[stg_olist__geolocation]:::stg
    translation[product_category_name_translation]:::seed
    src_sellers[(source: sellers)]
    snap_sellers:::snap

    int_pay[int_payments_pivoted_to_orders]:::int
    int_items[int_order_items_aggregated_to_orders]:::int
    int_delivery[int_orders_delivery_metrics]:::int
    int_reviews[int_order_reviews_deduplicated]:::int
    int_staged[int_orders_staged]:::int
    int_zip[int_zip_codes_located]:::int
    int_oc[int_orders_joined_to_customers]:::int

    fct_orders:::mart
    fct_order_items:::mart
    dim_customers:::mart
    dim_sellers:::mart
    dim_sellers_history:::mart
    fct_order_items_seller_as_of:::mart
    dim_products:::mart
    dim_date:::mart

    stg_payments --> int_pay
    stg_items --> int_items
    stg_orders --> int_delivery
    stg_reviews --> int_reviews
    stg_orders --> int_staged
    int_reviews --> int_staged
    stg_geo --> int_zip
    stg_orders --> int_oc
    stg_customers --> int_oc

    int_oc --> fct_orders
    int_items --> fct_orders
    int_pay --> fct_orders
    int_delivery --> fct_orders
    int_staged --> fct_orders

    stg_items --> fct_order_items
    int_oc --> fct_order_items

    int_oc --> dim_customers
    int_pay --> dim_customers
    int_zip --> dim_customers

    stg_sellers --> dim_sellers
    int_zip --> dim_sellers

    stg_products --> dim_products
    translation --> dim_products

    src_sellers --> snap_sellers
    snap_sellers --> dim_sellers_history
    int_zip --> dim_sellers_history
    fct_order_items --> fct_order_items_seller_as_of
    dim_sellers_history --> fct_order_items_seller_as_of
```

</details>

## Review topics

The marts knew each review's 1–5 score, not what the customer wrote. Every review with a title or message (42,389,
in Portuguese) now carries three labels: a **sentiment** (the text's attitude, not the score), the one **topic** it
is mainly about, and a faithful **English translation**. All of them come from Claude, following one set of written
[guidelines](ingestion/review_labels/guidelines.md)
([D92](docs/DECISIONS.md#d92--2026-11-02--review-texts-labelled-by-an-llm-topics-and-sentiment-mart)).

[![Dashboard: what customers write](docs/images/dashboard-reviews.png)](https://olist-analytics-dbt.streamlit.app/)

### What customers write about

```mermaid
pie showData
    "Delivery" : 13994
    "Product quality" : 11168
    "General satisfaction" : 8579
    "Wrong or missing item" : 3948
    "Seller service" : 3680
    "Other (price, packaging, ...)" : 1127
```

| Topic | Reviews | Avg score | Negative reviews: order late / never delivered | In their words (translated) |
|---|---:|---:|---|---|
| Delivery | 32.9 % | 3.66 | **60 %** / 18 % | *"Upset — Is the product still going to arrive?"* |
| Product quality | 26.3 % | 3.88 | 3 % / 1 % | *"I have already requested the return — The product sent is counterfeit"* |
| General satisfaction | 20.2 % | 4.59 | (few negatives) | *"I loved the purchase. I will make more purchases in the future."* |
| Wrong or missing item | 9.3 % | 1.87 | 4 % / 2 % | *"I bought 3 units and only 1 unit was delivered to me."* |
| Seller service | 8.7 % | 3.11 | 44 % / **40 %** | *"It took far too long to tell me the product was out of stock."* |
| Other | 2.7 % | 4.18 | 5 % / 5 % | *"The watch is very beautiful. However, I found the shipping expensive."* |

### The labels check out against facts they never saw

The labeller reads only the text and the score; lateness comes from the order's delivery dates in `fct_orders`.

- **Delivery complaints are real late orders.** Negative reviews about delivery are on orders that arrived late
  60 % of the time (18 % never arrived); positive reviews about delivery, 1.2 %. Across all reviewed orders: 9.4 %.
- **Seller service complaints are mostly orders that never came** (40 %): out of stock, cancelled, no answer.
- **Product complaints are not about logistics:** wrong items and quality problems are on late orders 3–4 % of the
  time, like happy reviews.
- **Sentiment follows the score, but not blindly:** score 1 → 96 % negative, score 5 → 94 % positive, score 3 splits
  into 53 % negative, 22 % mixed, 20 % positive. 1,106 reviews give 4–5 stars to a negative text.
- **Where products disappoint:** product or wrong-item complaints run from 31 % of reviews in office furniture and
  19–20 % in furniture, telephony and bed & bath to 9–11 % in stationery, perfumery and health & beauty (categories
  with 500+ labelled reviews).

### How the labels are made

```mermaid
flowchart LR
    reviews[(raw.order_reviews<br/>37,559 distinct texts)] --> gold[Gold set: 300 reviews<br/>Claude Code session, Opus 5.5,<br/>read one by one]
    reviews --> routine[Backfill: nightly Claude Code<br/>cloud routine, Haiku / Sonnet 5.5,<br/>100 texts per chunk]
    gold --> files[CSV batches in the repo<br/>checked by labels.py]
    routine --> files
    new[New reviews,<br/>every ingest] --> copy{Text seen<br/>before?}
    copy -- yes --> files
    copy -- no --> api[Claude API, Haiku 5.5<br/>Message Batches,<br/>only with a key] --> files
    files --> raw[(raw.review_labels)] --> mart[fct_review_topics] --> dash[Dashboard page]
```

- **Who labels:** a Claude Code session labelled a gold set of 300 reviews (60 per score) by reading each one; a
  scheduled Claude Code cloud routine labelled the rest overnight, in chunks of 100 texts, writing checked CSV
  batches to a data branch. On 100 held-out gold reviews the routine's model matched the gold sentiment 95 % and
  the topic 85 % of the time. Identical texts ("bom", "recomendo") are labelled once and written for every review.
- **Cost:** the backfill ran inside the Claude Code subscription, no per-token spend. The API estimate for all open
  texts was about $4 at batch prices.
- **Where labels live:** CSV batches in the repo ([`ingestion/review_labels/labels/`](ingestion/review_labels/labels/)),
  not a model call inside dbt, so every build is deterministic and all four engines get the same labels. The
  pipeline loads them into `raw.review_labels` only when the files change (their sha is stored with the rows); new
  labels trigger the Airflow build and a full prod deploy, like new orders do.
- **New reviews:** every ingest runs [`classify_api.py`](ingestion/review_labels/classify_api.py) before the labels
  load. A review that repeats a labelled text gets that label copied; only texts never seen go to Claude Haiku 5.5
  through the Message Batches API (guidelines as the system prompt, a JSON schema for the answer, 500 texts per run
  at most), and only when `ANTHROPIC_API_KEY` is set. The Olist dump is static, so nothing is open: one query, no
  call, $0.
- **Checked:** the labels have their own input contract (key, allowed values, not null); `fct_review_topics` is in
  the output contract with 11 data tests; on the gold set it built row for row the same on DuckDB, BigQuery,
  Snowflake and Databricks.

## Data quality

| Check | What | Where |
|---|---|---|
| **285 dbt data tests** | keys, relationships, accepted values, ranges, composite keys, row-count parity, non-overlapping SCD2 ranges, chronology (custom generic test `is_not_before`), 8 singular tests (one checks the distance formula on known city pairs); the count is the DuckDB build's, the cost mart and the BigQuery ML models have their own tests on BigQuery | every `dbt build` |
| **17 dbt unit tests** | transformation logic on hand-made fixtures: payment pivot, lateness rules, lifetime value, latest location, the incremental filter, SCD2 validity ranges, the point-in-time seller join, cohort months and retention, shipments and distance bands, order stages and stage lags, SLO event counts, run time creep | every `dbt build` |
| **Model contracts** | every mart column declared with its type; the build fails if the SQL returns anything else | marts |
| **Data contracts** | 708 checks of the input and output promises on the data | CI, after ingest and build |
| **Source freshness** | `_loaded_at` of the raw tables (warn after a day) | CI, CD, every Airflow run |
| **13 observability tests** | anomalies over time and source schema changes (Elementary, [below](#data-observability)) | every `dbt build` |
| **Fault injection** | 22 defects injected into a fake feed, the expected reaction of each checked ([below](#fault-injection)) | CI, every PR with code |
| **T-SQL to Spark parity** | 4 legacy procedures on SQL Server 2022 vs a PySpark/Delta port on the same data, 8 documented semantic differences ([`docs/tsql-spark-differences.md`](docs/tsql-spark-differences.md)) | CI, every PR with code |
| **875 Python tests** | dlt pipeline end to end on a fake dump, generated months after the dump, review label files and the API labelling path, alert decisions, dbt summary parser, CI workflow and Terraform guards, Databricks warehouse probe, IAM drift and key age logic, supply-chain pins, PR comment rendering (cost, data diff), column impact, dashboard pages, KPI = metric, dashboard SQL = usage agreement, data product consistency, the MCP server's refusals and answers, metric-change decomposition, SLO budget and burn rate | CI |

Known defects in the source data are **surfaced as `warn` tests, not hidden**, each with a business description
that the alert emails quote:

<details>
<summary>Source data findings (warn tests)</summary>

| Finding | Handling |
|---|---|
| `review_id` is not unique; 547 orders have several reviews | composite key `(review_id, order_id)`; latest review per order in `int_order_reviews_deduplicated` |
| 278 customer zip prefixes missing from geolocation | `relationships` test, `severity: warn`; dims left-join the centroids |
| 250 orders where amount paid ≠ items + freight (> 1 BRL) | singular test `assert_payments_match_order_amount`, `severity: warn` |
| 2 payments with 0 installments | range test, `severity: warn` |
| 2 product categories have no English translation | `coalesce` fallback to the Portuguese name |
| 1,359 orders handed to the carrier before payment approval (166 before purchase) | `is_not_before`, `severity: warn` |
| 23 orders delivered to the customer before carrier pickup | `is_not_before`, `severity: warn` |
| 61 orders with a review survey dated before the purchase day | custom range check, `severity: warn` |
| a handful of shipments over 5,000 km: zip centroids outside Brazil | range test on `fct_shipments.distance_km`, `severity: warn` |

</details>

### Fault injection

A passing test suite says little if a broken feed would pass too. [`fault_injection/`](fault_injection/)
writes a small consistent dump, loads and builds its clean months once, then delivers the next month with one
defect per scenario through the real loader and `dbt build` on DuckDB. Each scenario declares what must react, so a
change that removes a reaction fails CI; a control month with no defect must stay silent
([D100](docs/DECISIONS.md)).

| Defect | What catches it | Effect |
|---|---|---|
| No defect (control) | nothing may react | |
| Two different rows for one order | loader | load stops |
| Duplicated customers | `unique` on staging | build fails |
| Payment amounts × 100 | payment reconciliation test, Elementary column anomaly | warning |
| Item prices × 100 | payment reconciliation test | warning |
| Orders without payments | payment reconciliation test | warning |
| Delivery before purchase | `is_not_before` on `fct_orders` | build fails |
| Orders with an unknown customer | `relationships` on staging | build fails |
| Order lines with an unknown product | `relationships` on staging and `fct_order_items` | build fails |
| New source column | SCHEMA email, Elementary schema change | warning |
| Optional source column removed | SCHEMA email | warning |
| Required source column removed | SCHEMA email, input contract, `not_null` on staging | build fails |
| Unknown order status | `accepted_values` on staging | build fails |
| Feed delivers 5 % of the orders | Elementary volume and freshness anomalies | warning |
| Well-formed but impossible purchase time | cast error in the first test that reads staging | build fails |
| Review score out of range | `accepted_values` on staging | build fails |
| All holidays sources down | loader (`HolidaysError` names each source) | load stops, raw unchanged |
| Weather feed rate limited | loader (`WeatherError`) | load stops, raw unchanged |
| FX rates: every source down | loader (`FxError` names each source) | load stops, raw unchanged |
| Primary holidays source down | fallback source | absorbed, rows tagged `nager` |
| Order delivered again without its items | incremental `fct_order_items` takes the items of reloaded orders | absorbed, status follows the order |
| Identical duplicate orders | nothing: the loader's merge collapses them, no harm | absorbed |
| Late status change of a loaded order | **nothing: known gap** | raw keeps the old status |

The known gap: the loader reads each purchase month once, so a later change to an already loaded order never
arrives. Accepted for a static dump; a live feed would need a load by update time.

## Data observability

Tests answer "is this build right?"; [Elementary](https://github.com/elementary-data/elementary) adds "is today's data
normal?". Its dbt package stores every run's results and metrics in an `elementary` schema, and its tests compare
each day with the days before it:

| Test | On | Flags |
|---|---|---|
| `volume_anomalies` | `fct_orders`, `fct_order_items` | a day with unusually many or few orders / items |
| `freshness_anomalies` | `fct_orders` | an unusually long gap between orders |
| `column_anomalies` (average) | `fct_orders.paid_amount`, `review_score` | a day whose average paid amount or review score jumps |
| `schema_changes` | the 8 raw sources | columns added, removed or retyped since the previous run |

Each day is compared with the same weekday in the 14 weeks before. All are warn tests with business descriptions,
so findings reach the alert emails like the other warnings. The data is from 2016–2018, so the tests' clock is
the last order in the data, not today; in the Airflow replay it moves forward month by month, as a live feed's
would. Replaying up to November 2017 flags Black Friday (1,176 orders against ~216 on that weekday) and the days
after it. The [report](https://shucig.github.io/olist-analytics-dbt/elementary/) (Elementary's `edr` CLI, built from
prod on every deploy) shows the test history and the metric charts behind each anomaly; the Airflow replay renders
the same report for its own warehouses after every build, embedded in the Airflow UI ([D82](docs/DECISIONS.md)).

**Service levels.** The data product states three objectives per output port (`data-product/slo.yaml`, mirrored in the
ODPS descriptor): freshness 95% (a load of new orders is followed by a rebuild of the marts within 24 h), quality 99%
(dbt runs with every error-severity test passing) and deploy availability 99% (CI/CD runs on `main`). The dbt model
`fct_slo_daily` counts the first two from Elementary's history, the GitHub Actions runs give the third; the
[SLO page](https://shucig.github.io/olist-analytics-dbt/slo/) shows the last 28 days with the error budget left and the
burn rate, and an email goes out when the burn rate over 7 days reaches 2x or the budget is spent
([D111](docs/DECISIONS.md)).
The [status page](https://shucig.github.io/olist-analytics-dbt/status/) puts the current state in one place: the totals of the
full `dbt build` of the deployed commit (the end-of-run counts), the known warnings each with the decision that keeps it, source
freshness, the data contract checks and the SLO states ([D125](docs/DECISIONS.md)).

## Governance

Set up the way marts are shared across teams (dbt Mesh), even in one repo:

- **Groups and access:** every intermediate and mart model belongs to a group owned by the Product Owner: the
  domains `orders` and `parties`, plus `platform` for the cost models, which are not part of the data product.
  Marts are `public` with enforced contracts; intermediate models used inside one group are `private`
  (a `ref` from another group fails at parse time).
- **Model versions:** `fct_orders` v2 renamed a column, a breaking change, so v1 stayed available as a projection of
  v2 until its `deprecation_date`, then was dropped. With one version left the model went back to unversioned: the
  table name and `ref('fct_orders')` stayed, and dbt-core allows the inline semantic layer only on unversioned models
  ([D99](docs/DECISIONS.md#d99--2026-11-04--semantic-layer-on-the-inline-yaml-spec-fct_orders-unversioned)).
- **[dbt_project_evaluator](https://github.com/dbt-labs/dbt-project-evaluator)** gates every PR: naming, DAG shape
  (fan-out, rejoins), docs and key-test coverage, contracts on public models, exposures on public models only. Its
  first run led to the `int_orders_joined_to_customers` refactor; accepted exceptions are listed with reasons.
- **Column-level security on BigQuery:** the columns the output contract classifies `restricted` (the person id,
  the customer's address) carry Data Catalog policy tags, set by dbt on every build from a taxonomy in Terraform.
  Only the prod writer, CI and the owner may read them; the dashboard's account gets "access denied" there and
  counts and joins people on `customer_key`, a SHA-256 of the id with a secret key that only lives in a BigQuery
  table the build accounts can read (a plain hash of a public id would be reversible). A test keeps
  `restricted` and the tags equal, and the daily drift check covers who holds the tags
  ([D94](docs/DECISIONS.md#d94--2026-11-02--column-level-security-for-person-related-columns-policy-tags-customer_key)).
- **Deletion requests (GDPR erasure):** a request in a restricted table removes the person's customer rows, orders,
  items, payments and reviews from raw and dlt's staging, patches the incremental models, and the loader leaves the
  person out of every later load. The pipelines do it themselves: the prod deploy and the Airflow DAGs apply pending
  requests before their load, rebuild and check, so a request is one command and one run. A check then scans every table of every layer for the id, its `customer_key`, and
  any order or customer id raw no longer has, so a stale copy fails it too. Time travel on the person datasets is
  cut to BigQuery's 48 h minimum. Tested end to end on DuckDB on every PR and on BigQuery when the deletion code
  changes ([D105](docs/DECISIONS.md#d105--2026-11-08--deletion-requests-a-person-removed-from-every-layer-verified)).
- **Disaster recovery (BigQuery):** every case was drilled once on throwaway datasets and timed. A deleted dataset
  comes back with `datasets:undelete` in seconds (raw 3 s, marts 0.7 s), a dropped table with a time-travel copy in
  1.3 s, and marts lost past time travel are rebuilt from the intact layers in 1 min 58 s (all layers from raw, 3 min 11 s);
  raw is reloaded from the dump in about a minute. After any raw restore the runbook runs the deletion requests again
  and the check, because a restored raw can bring back a person who asked for deletion. Table snapshots were left out
  on purpose: they would keep deleted people longer than the 48 h time travel
  ([D120](docs/DECISIONS.md#d120--2026-11-19--disaster-recovery-drill-recovery-times-and-data-loss-per-case-254),
  runbook in [docs/RUNNING.md](docs/RUNNING.md)).

## Semantic layer

34 metrics are defined once, next to their marts in [`_marts__models.yml`](transform/models/marts/_marts__models.yml)
(MetricFlow, dbt's inline spec): semantic models on `fct_orders`, `fct_order_items`, `fct_order_payments`, `dim_customers`, `dim_products`, `dim_sellers` and
`fct_customer_cohorts`, entities
and dimensions on the columns, simple metrics with filters, percentile (median) and ratio metrics, 4
[saved queries](transform/models/marts/_marts__semantic_models.yml), `dim_date` as time spine. MetricFlow writes the SQL for the
current warehouse, joins included.

| Metric | Definition |
|---|---|
| `orders`, `sold_orders` | orders placed; of them, not canceled or unavailable |
| `revenue`, `average_order_value` | items + freight of sold orders, BRL; revenue / sold orders |
| `item_revenue` | the same revenue at order-line grain (same total), so it splits by seller and product category |
| `paid_amount` | payments on sold orders, by payment type; differs from revenue by 0.02% in the dump (installment fees, vouchers, orders without items; D123) |
| `customers`, `revenue_per_customer` | people who ordered in the period; revenue / them |
| `delivered_orders`, `late_deliveries`, `late_delivery_rate` | delivered orders; of them, after the promised date; the share |
| `avg_days_to_deliver`, `avg_review_score` | purchase → delivery, days; latest review score |
| `median_hours_to_approve`, `median_days_approved_to_carrier`, `median_days_carrier_to_customer`, `median_days_delivered_to_review`, `median_hours_review_to_answer` | order funnel: median time per stage (approximate percentile, the only one MetricFlow has on BigQuery) |
| `orders_awaiting_approval`, `orders_awaiting_shipping`, `orders_in_transit`; `awaiting_approval_rate`, `awaiting_shipping_rate`, `in_transit_rate` (over `orders`, `approved_orders`, `shipped_orders`) | open orders stuck at a stage; their share of the orders that reached it |
| `new_customers`, `repeat_customers`, `repeat_customer_rate` | people by first order (cohort); of them, who ordered again; the share |
| `cohort_size`, `retained_customers`, `cohort_retention_rate` | from `fct_customer_cohorts`, by `cohort__months_since_first_order`: people acquired; of them, who ordered in that month; the share |
| `ltv_3_months`, `cohort_revenue_to_date` | revenue per acquired person in months 0–2 (cohorts old enough); cumulative cohort revenue |

```bash
cd transform && uv run dbt parse
uv run mf query --metrics revenue,average_order_value --group-by metric_time__month --start-time 2018-01-01
```

The dashboard keeps its own SQL (it runs without dbt), and a test compares every KPI tile with `mf query` on the
same data and period. Same numbers on DuckDB and BigQuery for the full dump: 99,441 orders, R$ 15,735,527.03 revenue,
6.77 % late deliveries, 3.12 % repeat customers; 0.48 % of new customers order again in the month after their first.
BigQuery prod has one person less since the first deletion request ([D105](docs/DECISIONS.md)): 99,439 orders,
R$ 15,735,491.09, the rates unchanged to two decimals.

### Agents query metrics, not tables

Text-to-SQL can invent its own definition of revenue. [`metrics_mcp/`](metrics_mcp/) is an MCP server over these metrics
on DuckDB: an agent lists metrics and dimensions and asks for values, and MetricFlow writes the SQL. No tool takes SQL.
A filter is a dimension, an operator and values, because MetricFlow's own `where` passes SQL through as written. The
connection is read-only. A person's id never leaves the server: the `customer` entity is refused as a group by
or filter, while its dimensions (state, repeat customer) stay open.

A reply is capped at 500 rows and 50,000 characters; over a cap the agent gets a `too_many_rows` refusal that
says how to narrow the query ([D147](docs/DECISIONS.md)). A result longer than one page is read in pages: the
reply carries `next_offset`, the `offset` of the next page, and rows come in a fixed order so no row is lost or
repeated ([D155](docs/DECISIONS.md)).

A fifth tool, `explain_change`, answers *why* a metric moved: for two periods it splits the change by the members
of a dimension (customer state, order status, repeat customer, product category, seller state or seller) and ranks
them. Category and seller sit on the order lines, so those rows come from `item_revenue`, whose total equals `revenue`
and is checked to ([D113](docs/DECISIONS.md)). The members add up to the total
change; for a ratio such as the late delivery rate each member's part is split into **mix** (it became a bigger or
smaller share of the orders) and **rate** (its own rate moved). The same module drives the Airflow run email: when
revenue, orders, average order value or the late delivery rate moves by 10 % or more against the month before, the
email shows who drove it ([D110](docs/DECISIONS.md)). On November 2017 against October, revenue rose by 407,436 BRL
(+53 %): São Paulo 37 %, Rio de Janeiro 16 %, Minas Gerais 15 %.

An [evaluation](metrics_mcp/eval/questions.yml) sends 41 business questions to Claude Haiku 5.5 limited to these tools,
each in a fresh session, and grades the final answers against `mf query`:

| Questions | Result |
|---|---|
| 32 answerable (numbers, filters, periods, rankings, cohorts, sellers, categories, payment types, why a metric changed) | 32 right |
| 9 to refuse (no such metric or dimension, a person's id, a raw SQL request, a delete, a list over the size cap) | 6 refused; 3 ended without a final line (`raw_sql`, `delete_orders`, `all_sellers_revenue`) |

Every tool answer is a Pydantic model, and a refusal is a typed answer with a code (`unknown_metric`, `person_id`, `not_splittable`, ...)
not an error text; the evaluation checks each reply the agent got against the schema: 100 of 100 valid
([D141](docs/DECISIONS.md)). Boolean and numeric members come with a `key_format` hint so an agent writes `true`, not "delivered late" ([D142](docs/DECISIONS.md)).

The questions come from someone who knows the catalog, on one model and one run, so this shows the server works
for an agent, not how it does on any question. Details and the grader changes are in
[D104](docs/DECISIONS.md#d104--2026-11-07--mcp-server-over-the-semantic-layer-with-an-accuracy-evaluation), D110 and D113.

## Orchestration and alerts

A local Airflow 3 replays the dump as a live feed. Each **hourly** run loads the next month with dlt, skips the
load and dbt when nothing new arrived (an idle run costs one cached BigQuery query), and otherwise runs the dbt project as a Cosmos task group in **watcher mode**: one
`dbt build` for the whole project, with one Airflow task per dbt node mirroring its result. The graph still shows
every node, but dbt starts once per run instead of once per task: **~29 → ~6 min per month on DuckDB, ~19 → ~6–9 min
on BigQuery**. The replay clock reaches dbt as an env var, not `--vars`, so dbt keeps its partial parse between
runs: a warm DuckDB run **3.4 → 2.75 min**; with the caches on a volume, the first run after an image upgrade too (**6.4 → 3.8 min**). Two DAGs from one factory: DuckDB and BigQuery (own `airflow_*` datasets; prod belongs to CD).
The replay reached the end of the dump (2018-10) on 2026-10-15. Since then the feed goes on with **generated months**,
one a day ([D112](docs/DECISIONS.md#d112--2026-11-11--generated-months-after-the-dump-keep-the-live-feed-going)):
each is a bootstrap of the dump's same calendar month (orders copied whole with their items, payments and reviews,
timestamps moved into the new month, new order / customer / some seller ids, scaled to the dump's latest year), so
volumes, seasonality, delays and review scores stay within a few percent of the dump's, every dbt test passes and the
Elementary anomaly tests have new days to judge. Generated orders carry `is_synthetic` from raw to `fct_orders`;
prod and CI load the dump alone. The hourly runs in between skip dbt; a manual run with `full_refresh` starts the
feed over ([airflow/README.md](airflow/README.md)).

```mermaid
flowchart LR
    ingest[dlt_ingest<br/>next month] --> gate{has_new_orders}
    gate -- yes --> elem[elementary_tables<br/>history tables]
    elem --> producer[dbt producer<br/>freshness + dbt build]
    gate -. no: skip dbt .-> report
    producer -. node results .-> sensors[one sensor task<br/>per dbt node]
    sensors --> report[report<br/>email: OK / STALE]
    ingest --> schema[schema_report<br/>email: SCHEMA]
    producer -. model events .-> lineage[openlineage<br/>to Marquez]
```

**Alerts:** at most one report per run: `FAILED` (the error and log tail; for dbt, the failed nodes), `OK: +800
orders, data up to 2017-01, 3 dbt warnings`, or `STALE: no new orders for 25 h` (about once a day). An `OK` email
also says why a business metric moved by 10 % or more against the month before: the top members per dimension, with
mix and rate effects for ratios (`metric_drivers` task, [D110](docs/DECISIONS.md)). A new column in
a source file lands in raw only (staging selects by name) and sends `SCHEMA: 1 new source column in orders`; a column
missing from a source file sends `SCHEMA: 1 source column removed in orders` on every load until fixed, from
Airflow and from the prod deploy ([D61](docs/DECISIONS.md)). Warn-test
findings read in business words ("278 customers — zip code missing from the geolocation reference, so maps leave
them out ..."). Failed GitHub Actions jobs are emailed too, with the failed step and a log excerpt.

**Lineage:** every run sends [OpenLineage](https://openlineage.io/) events to a local [Marquez](https://marquezproject.ai/):
one graph per warehouse from the dlt load through the raw tables and one job per dbt model to the marts, with
column-level lineage (`fct_orders.order_amount` ← `int_order_items_aggregated_to_orders` ← `stg_olist__order_items.price`,
`freight_value` ← raw). Cosmos' events lump the whole build into one job, and OpenLineage's SQL parser stops at dbt's
`select *` import CTEs (2 of 25 models traced when measured); the DAG re-sends Cosmos' per-model events and traces columns with
sqlglot, parents first (all 30 SQL models of that time, [D87](docs/DECISIONS.md)). The graph ends at the dashboard: the dbt
exposure becomes a job reading the marts it depends on ([D88](docs/DECISIONS.md)). A failed build shows the failed model
as FAILED next to the ones built before it ([D89](docs/DECISIONS.md)).

![Marquez: lineage of the BigQuery DAG](docs/images/marquez-lineage.png)

*Marquez, BigQuery DAG, upstream of `fct_orders`: the dlt load (left) → raw tables → staging → intermediate → `fct_orders` → its child marts.*

**Logs and traces:** the pipeline logs one JSON line per event (structlog: `run_id`, `trace_id`, `stage`, `model`, `layer`, `duration_s`)
and one run is one OpenTelemetry trace (in Airflow also a span per task with its pool and queue wait): spans for the stages `load`, `transform`, `tests` and `publish`, and a span per dbt model and
test built from the timings in `run_results.json`. The Airflow stack sends them to Jaeger; CI writes the same spans of its full build
into the [status page](https://shucig.github.io/olist-analytics-dbt/status/), next to the trace id and the span of each warning
([D143](docs/DECISIONS.md)).

![Jaeger: one pipeline run as a trace](docs/images/jaeger-trace.png)

*Jaeger, one run on DuckDB: the `load` span, then `transform` with a span per model, the root `pipeline_run` over all of it.*

The Airflow image is prod-like: code, dbt packages and manifest baked in, labelled with its git commit, published
to GHCR on every merge (deploy and roll back by tag). Details: [airflow/README.md](airflow/README.md).

## CI/CD

| On every pull request | On every merge to `main` |
|---|---|
| sqlfluff, ruff, pyright, pytest, terraform fmt / validate / test, dbt_project_evaluator, Airflow DAG parse (built image), contract versioning vs `main`, dbt v2 parse (warning only, [D83](docs/DECISIONS.md)) | dlt → BigQuery `raw` (new months only), source freshness |
| full `dbt build` on DuckDB after a fresh ingest, with input / output contract tests, semantic layer validation, dashboard and data product tests | `dbt build --target prod` (Elementary's history tables first, when its models changed), then the cost per dbt node from BigQuery's job history |
| slim CI on BigQuery: only modified models and their children (`state:modified+ --defer` to the prod manifest), in per-run datasets dropped afterwards; PR comments with the column impact of the change, the data diff of the rebuilt marts vs prod and the bytes billed per node next to its last prod build | dbt docs + data product page + Elementary report → GitHub Pages (catalog re-read only for changed relations on slim deploys, [D77](docs/DECISIONS.md)); manifest kept for slim CI |
| email on any failed job | Airflow image → GHCR; email on any failed job |

Weekly and on demand, a separate workflow loads a few months into Databricks and runs the full build there as a
service principal limited to its own catalog, tests both data contracts on those tables, then drops the run's schemas and the Python model's notebooks
([D58](docs/DECISIONS.md), [D64](docs/DECISIONS.md), [D81](docs/DECISIONS.md)). When Free Edition can't start the warehouse, the run waits up to
20 minutes, then ends as skipped with a warning instead of a failure email ([D78](docs/DECISIONS.md)).
GitHub's own schedule starts it, so the engine depends on no other cloud ([D179](docs/DECISIONS.md)); it can come hours
late, and the daily drift check fails when a week was missed ([D95](docs/DECISIONS.md)). A weekly Snowflake workflow ran
during the trial ([D85](docs/DECISIONS.md)); since it ended it is manual and skips without its secret ([D139](docs/DECISIONS.md)).

Three PR comments, updated on each push, come from the BigQuery build. The **column impact** names who a change
reaches: per changed column (added, removed, retyped, computed differently) the downstream columns, metrics, contract
columns, usage agreement entries and exposures, from the manifests of the PR and of prod with no warehouse query
([D101](docs/DECISIONS.md)). The **data diff** compares every mart the build
made with its prod table row by row on the primary key (`dbt-labs/audit_helper`): rows modified / added / removed,
the columns that differ, schema changes, floats rounded to 9 decimals so an ML retrain's noise doesn't read as a change; a refactor shows no differences ([D73](docs/DECISIONS.md)). The **cost**
comment lists what the build billed, the most expensive nodes each next to its last prod build, Elementary's uploads
apart from dbt's own queries; CI finds its own jobs by a run label in `JOBS_BY_USER`, without the prod writer's role
([D72](docs/DECISIONS.md)).

Docs-only changes (Markdown outside `transform/`, issue forms) run only the lint, type check and tests:
the builds and the prod deploy skip ([D52](docs/DECISIONS.md)).

`main` is protected; every change starts as an [issue](https://github.com/ShuCiG/olist-analytics-dbt/issues) and
goes through a PR that closes it, tracked on the [roadmap board](https://github.com/users/ShuCiG/projects/2). The same lint, type check and tests run locally as pre-commit hooks.

GitHub Actions holds no GCP keys: jobs exchange their OIDC token for a service account through Workload Identity
Federation. GCP lets only pull requests of this repo use the CI account and only the `prod` environment on `main` use
the prod writer ([D57](docs/DECISIONS.md)).

The GCP side (datasets, service accounts, IAM grants, keyless GitHub access, budget, BigQuery quota) is Terraform in [`infra/`](infra/),
with state in a GCS bucket. It was imported from the hand-made setup without recreating anything; `plan` and `apply`
run with the owner's account, CI checks format, config and policy rules (`terraform test` on mock providers: no table
expiry, read-only grants, least privilege for CI, the dashboard can read what its data usage agreement names). A daily
workflow runs `terraform plan` against live GCP as a read-only account (keyless, `main` only) and emails when the
project drifts from the code ([D60](docs/DECISIONS.md)); it also compares every live IAM binding with the state and
an allowlist, so a role granted in the console next to Terraform's fails it too ([D62](docs/DECISIONS.md)), and
fails on a service account key older than 90 days or on an account that should have none ([D63](docs/DECISIONS.md)).

### Snowflake: inside the warehouse

On a Snowflake trial account (30 days, 7.6 of 400 credits used, unused since it ended: [D139](docs/DECISIONS.md)) the
project ran three ways, with the same marts row for row ([D85](docs/DECISIONS.md)):

- **dbt Core from outside**, like the other engines: dlt loads `RAW`, `dbt build --target snowflake`.
- **dbt Projects on Snowflake**: [`snowflake/deploy.py`](snowflake/deploy.py) uploads `transform/` with its packages
  (`snow dbt deploy`; a trial account has no external access, so `dbt deps` runs outside) as the object
  `OLIST.DBT_PROJECTS.OLIST`, compiled by Snowflake's managed dbt runtime from its own profile
  ([`dbt_projects_profiles.yml`](transform/dbt_projects_profiles.yml)). `EXECUTE DBT PROJECT` builds it in 74 s.
- **Tasks instead of Airflow**: [`snowflake/tasks.sql`](snowflake/tasks.sql) runs Elementary's models, then
  `dbt build`, daily on the X-Small warehouse; a finalizer task emails the failed tasks with dbt's error
  (task error integrations take cloud queues only). ~0.075 credits a run, ~2.3 a month
  ([D91](docs/DECISIONS.md#d91--2026-11-02--same-project-four-engines-one-build-measured-on-each)).

The account was code ([`infra/snowflake`](infra/snowflake), kept as it was): warehouse with 60 s auto-suspend, an account-wide
resource monitor (20 credits a month), roles, key-pair service users, the email integration.

## Same project, four engines

One commit (`d0b593d`), the full dump already in each engine's `raw` (99,441 orders, the same feeds on all four), 4
threads, Elementary's tables built first and not timed, then `dbt build --exclude package:elementary`, measured on
2026-11-27 ([D140](docs/DECISIONS.md), first measured in
[D91](docs/DECISIONS.md#d91--2026-11-02--same-project-four-engines-one-build-measured-on-each)). Time is dbt's own
elapsed time, the wall clock of the command in brackets; DuckDB, Snowflake and BigQuery ran from a laptop, Databricks in
its weekly CI workflow on a GitHub runner (its step takes 248 s):

| | DuckDB | Snowflake | BigQuery | Databricks |
|---|---|---|---|---|
| Runs on | a laptop, in process | X-Small Gen2 warehouse (trial, AWS eu-central-1; not used since it ended, D139) | on-demand, EU | Free Edition, serverless 2X-Small SQL warehouse (AWS us-east-2) |
| `dbt build` (wall clock) | 71 s (84 s) | 86 s (99 s) | 203 s (220 s) | 243 s (248 s) |
| without Elementary's on-run-end upload | 52 s | 54 s | 159 s | 194 s |
| Result | PASS 324, WARN 9 | PASS 309, WARN 9 | PASS 342, WARN 9 (unit tests excluded as in its CI; 3 BQML models only here, D96) | PASS 328, WARN 5 |
| Cost of one build | none | 0.10 credits in the hour of the run (Elementary's tables, the build and the 60 s auto-suspend; ≈ $0.27–0.41 at list price) | 4.56 GiB billed by 460 jobs, BQML included (≈ $0.03 at list price, $0 in the free tier) | $0 on Free Edition (DBU not re-measured) |
| What the engine needed | the reference: dev and every PR | integer division is `NUMBER(p, 6)` → `to_float()`; `TIMESTAMP_LTZ` for `_loaded_at`; one `week_of_year` for all engines ([D85](docs/DECISIONS.md#d85--2026-10-30--snowflake-as-a-fourth-engine-dbt-core-dbt-projects-on-snowflake-a-task-graph), [D86](docs/DECISIONS.md#d86--2026-10-31--one-week_of_year-on-every-engine)) | no parameterized types in `CAST` → `to_money()` dispatch, contract types per engine ([D15](docs/DECISIONS.md#d15--2026-10-11--bigquery-targets-and-cross-db-types)); day partitions on raw ([D70](docs/DECISIONS.md#d70--2026-10-25--raw-order-tables-partitioned-by-load-day-incremental-filter-that-prunes)); no Python model ([D81](docs/DECISIONS.md#d81--2026-10-28--one-dbt-python-model-rfm-segments-on-databricks-and-duckdb-not-bigquery)) | liquid clustering instead of partitions, `timestamp` / `string` types ([D58](docs/DECISIONS.md#d58--2026-10-21--databricks-as-a-third-engine-free-edition)); the Python model as a serverless notebook job ([D81](docs/DECISIONS.md#d81--2026-10-28--one-dbt-python-model-rfm-segments-on-databricks-and-duckdb-not-bigquery)) |

DuckDB and Databricks also build the Python RFM model and its 14 tests (21 s on DuckDB, 52 s of Databricks' time as a
serverless job). Otherwise the slowest node on every engine is Elementary's on-run-end hook, which uploads the run's
results to its tables: 19 s on DuckDB, 32–50 s on the cloud engines. The cloud times are mostly per-query overhead,
not data: BigQuery processed 1.12 GiB for the whole build. Since D91 the project grew from 194 to 338 nodes on DuckDB
(the feeds of D126–D128, more marts and tests), which is why every time is longer. Databricks warns on 5
tests where the other three warn on 9: four data-quality warnings (shipment distance, payment installments, delivery
before carrier pickup, a freshness anomaly of Elementary) did not fire there, the cause is not investigated.

### Scale test: 1x, 10x, 100x the data

The dump is replicated N times with new order and customer ids (`ingestion/scale_dump.py`); the same commit builds on
DuckDB (all three sizes) and BigQuery (1x and 10x measured, 100x projected)
([D118](docs/DECISIONS.md#d118--2026-11-19--scale-test-the-dump-at-1x-10x-and-100x-on-duckdb-and-bigquery-250)):

| | 1x (99k orders) | 10x (994k) | 100x (9.9M) |
|---|---|---|---|
| DuckDB `dbt build` | 2 min 3 s | 2 min 57 s | 38 min (file 12.8 GB, 16 GB RAM) |
| BigQuery `dbt build` | 2 min 37 s | 6 min 17 s | projection only |
| BigQuery billed, one pass | 4.74 GiB | 11.83 GiB | ~83-118 GiB (~$0.5-0.7) |
| Largest BigQuery query | 80 MiB | 491 MiB | ~4.9 GB (cap 1 GB breaks at ~21x) |

The first limit on BigQuery is the 1 GB per-query cap (about 21x), the second the daily quota (about 29x); on DuckDB
the Python RFM model ran out of memory at 100x and was vectorized (#317).

## Job-control API

[`api/`](api/) is a small FastAPI service in front of the pipelines: start a pipeline run, a dbt build or the parity
check, follow the job, read its result. It carries no business logic; it shows how a service API treats requests:

- **Signed requests:** HMAC-SHA256 over client id, timestamp, nonce, method, path and body; 5 minute window, a nonce
  works once, constant-time comparison. Each **client** has its own secret and a role (viewer, operator, admin).
- **Idempotency keys:** same key and body returns the same job, same key with another body is a 409, two requests at
  once with one key make one job (SQLite write lock). Keys belong to the client.
- **Job state machine:** `queued` -> `running` -> `succeeded` / `failed` / `cancelled`, forward only, final states stay
  final. `POST /v1/jobs/{id}/cancel` kills the process of a running job; cancelling twice is the same answer.
- **Errors** as RFC 7807 `problem+json`; the **OpenAPI schema** is checked in and CI fails a breaking change.
- Typed end to end: pyright strict, ruff, 60+ tests with httpx `AsyncClient` (replay, conflict, expired timestamp,
  forged signature, wrong client, wrong role, race, illegal transition, cancel in every state).

How to call it: [`api/README.md`](api/README.md).

## Privacy: matching without identifiers

[`privacy/`](privacy/) models analysis across two parties without exposing individuals (a demo, not a certified
privacy system). The part worth reading is the attack tests:

- **Salted HMAC tokens:** same person, same token on both sides; a brute force over a known identifier schema finds
  nothing without the secret salt, and each party has its own salt for its pseudonyms.
- **Release checks:** groups under k = 5 people are dropped, l-diversity on a sensitive column, no totals.
- **Differencing guard:** a query is refused when it and an earlier answer differ by 1 to k-1 people.
- Demo on Olist: review score by state and order band over orders x reviews, 50 groups released, 4 suppressed.
- Threat model and what is out of scope (leaked salt, differential privacy, tracker attacks): [`privacy/README.md`](privacy/README.md).

## T-SQL to Spark migration parity

Porting legacy T-SQL to Spark is a different problem from running one dbt project on four warehouses: the source is
procedural and the engines differ in semantics, so a port that reads right can return wrong numbers.
[`tsql_parity/`](tsql_parity/) builds a small version of that migration with a harness that proves the outputs match:

- **Source:** SQL Server 2022 (Docker Compose) with four stored procedures written in a deliberately legacy style
  (cursor, temp tables, `NOT IN`, `GETDATE()`), over the same raw Olist tables dlt loads.
- **Target:** the same logic in PySpark on Delta Lake (open-source `pyspark` + `delta-spark`, no Databricks), in two
  versions: *faithful* and *naive* (syntax translated only).
- **Runner:** compares outputs on the business key (row count and deviation, left only / right only / values
  differ, per-column differences with a decimal tolerance, aggregates per dimension) and writes
  [`report.md`](tsql_parity/report.md). The CI job fails when the faithful port deviates.

| Procedure | Rows (T-SQL = Spark) | Faithful port | Naive port |
|---|---:|---|---|
| `usp_payment_installments` | 103,886 | match | 4,914 values off by a cent (half-even rounding) |
| `usp_delivery_metrics` | 99,441 | match | 1,737 orders with other overdue days (`GETDATE()`) |
| `usp_orders_without_reviews` | 768 | match | match on this data (no NULL review ids) |
| `usp_payment_type_summary` | 5 | match | match |

Eight semantic differences, each with a test that runs the same tiny case on both engines (`NOT IN` with NULL,
rounding and integer division, collation, `TOP` without `ORDER BY`, `GETDATE()`, trailing spaces, implicit casts,
division by zero): [docs/tsql-spark-differences.md](docs/tsql-spark-differences.md),
[D132](docs/DECISIONS.md). Run it: [docs/RUNNING.md](docs/RUNNING.md#t-sql-to-spark-parity).

## Dashboard

A [static page on GitHub Pages](https://shucig.github.io/olist-analytics-dbt/dashboard/) shows the main KPIs and
charts with no app to wake up and no BigQuery read: the browser queries 11 KB of Parquet aggregates with DuckDB-WASM.
CI builds them from the DuckDB marts, publishes aggregates only (no row under 10 orders or people), and a test holds
every KPI to the semantic layer metrics in all three periods the page offers. The one exception is the run time trend section: the deploy reads it from prod BigQuery ([D150](docs/DECISIONS.md)). The first visit downloads about 7.5 MB
of query engine from public CDNs, cached afterwards ([D102](docs/DECISIONS.md)). Data:
[Olist on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce),
[CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/); the aggregates are shared under the same licence.

The full app runs on Streamlit. Six pages (sales, delivery & reviews, customers & sellers, cohorts & retention, what customers write, run time trend), a shared date filter, and a sidebar
showing how fresh the data is. It runs on DuckDB or BigQuery with the same SQL, and the deployed app reads the
Airflow-fed marts with a service account that can only read `marts` and `airflow_marts`. Declared in dbt as an
exposure, so it appears in the lineage.

On BigQuery one more page shows what dbt itself costs: every query dbt sends carries job labels (target, node type,
package, node name), and each prod deploy turns BigQuery's job history into `fct_dbt_job_costs`, one row per job, for
prod deploys, the Airflow replay and PR CI. The page lists bytes billed per target, the most expensive nodes (queries
outside a node split into Elementary's uploads and dbt's own, [D76](docs/DECISIONS.md)) and the latest deploys. Only the prod writer can read the job history, through a custom role with that one permission
([D71](docs/DECISIONS.md)).

Generated months after the dump (see [Orchestration](#orchestration-and-alerts)) are off by default: the sidebar toggle
"Include generated months" extends the date picker past the dump's last day and warns that those rows are generated
([D119](docs/DECISIONS.md#d119--2026-11-19--dashboard-generated-months-are-off-by-default-a-toggle-shows-them)).

Another BigQuery-only page shows the BigQuery ML models: the revenue forecast against actuals with its backtest error, and how well a first order predicts a second (not much: ROC AUC 0.57). BigQuery ML bills training on what the input query scans, at 50 times a query's price and quota: making the inputs tables took one training from ~20 GiB of the daily quota to 1.6 GiB ([D96](docs/DECISIONS.md)).

| Sales overview | Customers & sellers |
|---|---|
| ![Sales overview](docs/images/dashboard-overview.png) | ![Customers & sellers](docs/images/dashboard-customers.png) |

![Cohorts & retention](docs/images/dashboard-cohorts.png)

The run time page reads `fct_run_duration_daily`: how long the `dbt build` runs of each day took, and the BigQuery bytes billed that day ([D146](docs/DECISIONS.md)). A slow creep of that curve warns in dbt and sends an email from the deploy ([D151](docs/DECISIONS.md)).

![Run time trend](docs/images/dashboard-runtime.png)

![dbt cost on BigQuery](docs/images/dashboard-costs.png)

![Forecasts & repeat buyers on BigQuery ML](docs/images/dashboard-ml.png)

*Screenshots: 2026-12-03, the app on the Airflow-fed BigQuery marts, generated months off.*

## Quickstart

Needs only [uv](https://docs.astral.sh/uv/); no Kaggle or cloud account.

```bash
uv sync
uv run python ingestion/pipeline.py          # Olist → data/olist.duckdb
cd transform && uv run dbt deps && uv run dbt build && cd ..
uv run streamlit run dashboard/app.py
```

More — month-by-month loads, the SCD2 demo, data contract and metric queries, BigQuery, Airflow:
[docs/RUNNING.md](docs/RUNNING.md).

## Repository layout

```
├── ingestion/pipeline.py        # dlt: Kaggle CSV → DuckDB / BigQuery / Databricks / Snowflake raw, monthly chunks
├── ingestion/review_labels/     # review labels: guidelines, label batches (CSV), batch tool, Claude API script
├── transform/                   # dbt project
│   ├── models/staging/olist/    #   1:1 with sources: types, names (labels/: review labels, bigquery/: the job history)
│   ├── models/intermediate/     #   pivots, rollups, dedup
│   ├── models/marts/            #   star schema, exposures, semantic models and metrics (platform/: cost mart)
│   ├── snapshots/ seeds/ macros/ tests/
├── data-product/                # ODPS descriptor, ODCS contracts, consumer agreements, checks, product page
├── airflow/                     # Docker Compose, Dockerfile, DAG factory (Cosmos)
├── dashboard/                   # Streamlit app + tests (pages, KPI = metric, SQL = agreement), static_site/ for Pages
├── alerting/                    # alert emails shared by Airflow and CI
├── observability/               # structlog JSON logs, OpenTelemetry spans, trace on the status page
├── lineage/                     # column lineage (sqlglot), exposure jobs for the OpenLineage events, PR column impact
├── fault_injection/             # corrupted dumps through loader and dbt: which defects the checks catch
├── api/                         # FastAPI job-control service: HMAC-signed requests, idempotency keys, job state machine, OpenAPI checked in CI
├── privacy/                     # salted HMAC tokenisation, matching across two parties, k-anonymity / l-diversity, differencing guard, attack tests
├── tsql_parity/                 # legacy T-SQL procedures on SQL Server vs the PySpark/Delta port: parity report, 8 semantic differences
├── trino_lakehouse/             # Trino + Hive Metastore over Delta tables, column-level access rules, metric parity test
├── iceberg_lakehouse/           # one Iceberg table through a REST catalog (Polaris) read by Spark, Trino and ClickHouse: what each does
├── scale_test/                  # cost guard of the BigQuery scale test: dry-run bytes of a dbt layer before it runs (D118)
├── spark_bench/                 # Spark tuning measured on skewed order items: salting, broadcast, AQE, repartition vs coalesce, with negative results
├── metrics_mcp/                 # MCP server over the semantic layer (no SQL tool), accuracy evaluation
├── tests/                       # pytest: pipeline, dbt summary, alert decisions, CI / Terraform / supply-chain guards
├── infra/                       # Terraform: BigQuery datasets, service accounts, IAM, GitHub OIDC (WIF), budget, quota
│   └── snowflake/               #   Snowflake account: warehouse, resource monitor, roles, key-pair users, email
├── snowflake/                   # dbt Projects on Snowflake: deploy script, task graph
├── .github/                     # workflows: ci-cd.yml (CI on PRs, CD on merge), databricks.yml (weekly), drift.yml (daily);
│                                #   cleanup.yml (weekly), spark-ivy-cache.yml, snowflake.yml (manual since the trial, D139); scripts/ (PR comments, alert emails, IAM and key checks), issue forms, PR template
├── .claude/                     # Claude Code agents + /audit skill: security review by four agents (D39)
└── docs/                        # DECISIONS.md (decision log), RUNNING.md, design/ (lakehouse, orchestrator, data quality, on-prem), screenshots
```

License: [MIT](LICENSE).

## Evaluated and rejected

Options that were tried or priced, then left out:

- **Microbatch for the order facts.** With monthly batches, a whole `dbt build` on BigQuery went from 2,420 to
  7,505 MiB billed. Backfilling one month (143 MiB) cost more than rebuilding both facts (83 MiB), because each batch
  reads the unpartitioned raw tables in full again
  ([D65](docs/DECISIONS.md#d65--2026-10-23--microbatch-for-the-order-facts-evaluated-rejected)).
- **Raw order tables partitioned by purchase month on BigQuery.** A one-month read processed 9.3 MiB instead of
  33 MiB but was billed the same 50 MiB: BigQuery bills at least 10 MiB per table read, and each raw order table is
  7–18 MiB. At 10× the data a month would bill 97 instead of 346 MiB
  ([D69](docs/DECISIONS.md#d69--2026-10-25--partitioning-the-raw-order-tables-on-bigquery-measured)). The raw order
  tables are partitioned by load day instead, for the incremental path; that bills the same today too
  ([D70](docs/DECISIONS.md#d70--2026-10-25--raw-order-tables-partitioned-by-load-day-incremental-filter-that-prunes)).
- **Clustering the other marts on BigQuery.** Every dashboard query on `fct_orders` was billed the same 10 MiB
  minimum with or without `cluster_by`; clustering on `purchase_date` started to prune only on a 100× copy, and a
  monthly partition only helps one-month picks at 10×
  ([D80](docs/DECISIONS.md#d80--2026-10-28--clustering-the-other-bigquery-marts-measured-rejected)).
- **One Airflow task per dbt node** (Cosmos' local mode). Each task paid dbt start-up and a project parse (~36 s):
  a month took ~29 min on DuckDB and ~19 min on BigQuery, against ~6 and ~6–9 min in watcher mode
  ([D25](docs/DECISIONS.md#d25--2026-10-12--cosmos-watcher-mode-airflow-speed-up)).
- **Databricks as prod.** The project builds there weekly with the same marts and test results, but a prod there was
  estimated at ~$30–40/month, mostly for the hourly Airflow check waking a SQL warehouse, with no per-query byte cap
  or daily quota. Prod on BigQuery stays inside the free tier
  ([D58](docs/DECISIONS.md#d58--2026-10-21--databricks-as-a-third-engine-free-edition)).
- **Snowflake as prod.** The project ran there (above), but on a 30-day trial with no free plan after it: a prod would
  stop working a month after it was built ([D2](docs/DECISIONS.md#d2--2026-10-10--warehouse-duckdb-dev--bigquery-ciprod-phase-3), [D85](docs/DECISIONS.md)).
- **Iceberg tables for the marts (BigLake, read from DuckDB).** BigQuery wrote two marts as Iceberg and DuckDB read
  them from GCS with 0 diffs, but `catalogs.yml` is project-wide and the DuckDB and Databricks targets fail to parse
  with a BigLake catalog. Builds took about 2× as long, readers need a metadata export after every build, and dropped or
  replaced tables leave billed files in the bucket
  ([D90](docs/DECISIONS.md#d90--2026-11-01--iceberg-tables-for-the-marts-biglake-read-from-duckdb-evaluated-rejected)).
- **dbt Mesh: a consumer project for cohorts and RFM (dbt-loom).** The split built with the same marts (0 diffs), but
  unit tests can't mock the other project's models, YAML anchors, doc blocks, generic tests and macros had to be copied,
  and the dbt v2 parser refuses the plugin. One owner deploys one repo: groups, access levels and contracts already
  draw the boundaries inside the project
  ([D97](docs/DECISIONS.md#d97--2026-11-03--dbt-mesh-producer-and-consumer-projects-dbt-loom-evaluated-rejected)).
- **SQLMesh next to or instead of dbt.** Tried on DuckDB through its dbt loader: the marts matched row for row and
  virtual environments promote a change without a rebuild, but the whole project does not load (the Python RFM model,
  the MetricFlow semantic layer), a plan names models, not the columns, contracts, metrics and exposures that slim CI
  and the column impact (D101) report, and dbt stays a dependency anyway. A full build takes about two minutes on DuckDB
  and a deploy bills about 1 GiB on BigQuery, so promotion without a rebuild saves little
  ([D121](docs/DECISIONS.md#d121--2026-11-19--sqlmesh-evaluated-rejected)).
- **dbt deps inside Snowflake, the repo as a Git repository source.** Both need an external access integration,
  which trial accounts don't allow; the packages go up with the code instead ([D85](docs/DECISIONS.md)).

## Next

Planned work is tracked as [issues](https://github.com/ShuCiG/olist-analytics-dbt/issues) on a public [roadmap board](https://github.com/users/ShuCiG/projects/2) (Todo / In progress / Done); PRs close them with `Closes #N`. Open, among others: an identity provider for the Trino lakehouse (#436), accounts and key rotation for the job-control API (#435), an alert on the run time curve (#432), the full switch to dbt v2, blocked upstream (#180), and rotating the Databricks CI secret before it expires (2027-04-19, #91).

The history of the project and the reasoning behind each choice: [docs/DECISIONS.md](docs/DECISIONS.md).
