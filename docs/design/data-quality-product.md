# Design: data quality as a platform product

A design exercise (#524): data quality that many teams use on their own, not checks inside one pipeline. The repository
has the parts for one team: dbt tests with business descriptions, Elementary anomaly tests, ODCS contracts
(`data-product/`), SLOs with an error budget (D111), alert emails. This document is about what changes at a few hundred
teams. Nothing here is deployed.

## Users and their jobs

| User | Job | The product owes them |
|---|---|---|
| Producer (owns a table) | state what the table promises, hear about a break before consumers do | a check in minutes without a platform ticket |
| Consumer (reads it) | know whether today's data can be used | a status on the table, and a warning for what is downstream of a break |
| On-call | find the cause and close the incident | one incident per cause, with history and lineage |
| Governance | prove critical data is controlled | coverage and results, with who changed which rule |

## Requirements

- A check is declared once, versioned, owned by a team, and runs without the platform team's help.
- Checks run where the data is; data does not leave the engine.
- A consumer learns that a table is bad from the table's status, not from a chat.
- The cost of checks is visible and bounded.
- Alerts are few enough to be read.

**Non-goals:** repairing data, profiling everything "just in case", replacing unit tests of transformation code,
real-time validation of single events (that belongs in the producer's schema check).

## Numbers (assumed)

| Item | Value | Consequence |
|---|---|---|
| Teams / tables | 200 / 20,000, of them 2,000 critical | defaults for all, hand-written rules for the critical ones |
| Checks | 100,000 definitions, 500,000 executions/day ≈ 6/s | scheduling is small; scan cost is not |
| Cost | a full scan per check of a 1 TB table is unaffordable | checks read new partitions and are merged into one query per table |
| Results | 500,000 rows/day ≈ 180 M/year | an ordinary warehouse table |
| Time to detect | p95 < 15 minutes after a critical table's load | event trigger, not a nightly schedule |

## Defining a check

One declarative format is the source of truth; the UI and the API write the same files or records.

```yaml
table: sales.orders
owner: team-orders
criticality: critical          # decides paging and blocking
freshness: {max_age: 2h}
checks:
  - {type: not_null, column: order_id}
  - {type: unique, column: order_id}
  - {type: row_count_anomaly, sensitivity: medium}
  - {type: sql, name: paid_matches_items, severity: error,
     query: "select order_id from ... where ...", expect: no_rows}
```

- **Aligned with the data contract** (ODCS): schema, freshness and quality promises in the contract are compiled into
  checks, so the promise and its test cannot drift apart. The contract is what consumers agreed to; extra checks are
  the producer's own.
- **Versioned:** a result stores the rule version it ran; "the check passed yesterday" stays true after the rule
  changes.
- **Ownership is mandatory:** a check without an owning team is not accepted, and a team that disappears hands its
  checks over or they are disabled visibly.
- **Change control for critical tables:** loosening a threshold needs a review, and the diff is logged.

## Components

```mermaid
flowchart LR
  git[Check specs: git / UI / API] --> reg[Check registry]
  load[Pipeline: table loaded] --> ev[Events]
  ev --> plan[Planner: merge checks per table]
  sch[Schedule] --> plan
  reg --> plan
  plan --> exec[Executors: push-down SQL] --> eng[(Warehouse / lakehouse engines)]
  exec --> res[(Results store)]
  res --> eval[Evaluator: rules, anomalies]
  eval --> inc[Incidents: group, route, silence]
  lin[(Lineage graph)] --> inc
  eval --> status[Table status API]
  status --> cat[Catalog, BI banners, pipeline gates]
  inc --> notify[Chat, email, paging]
```

## Execution

- **Push-down:** a check is compiled into SQL for the engine that holds the table.
- **Event first:** a load event triggers the checks of that table and partition. A schedule remains only for freshness,
  which must fire exactly when no event arrives.
- **One pass per table:** all column metrics (nulls, distinct estimate, min, max, count) come from one aggregate query
  over the new partition, not one query per check.
- **Metadata first:** row count, freshness and min/max come from table metadata (Iceberg manifests, warehouse
  information schema) at almost no cost.
- **Budget:** each check's scan is measured and charged to the owning team; a table has a ceiling, above which checks
  are sampled or refused with a message.

## Deep dive 1: blocking and non-blocking checks

| | Blocking (gate) | Non-blocking (monitor) |
|---|---|---|
| Runs | before the data is published | after |
| On failure | the new version is not published, consumers keep the previous one | the data is published with a warning status |
| Use for | keys, schema, reconciliation of money | anomalies, soft business rules |
| Price | a false positive delays everybody downstream | consumers may read bad data for a while |

The gate is **write-audit-publish**: load into a place consumers do not read (an Iceberg branch, a staging table),
check it, then publish by moving one pointer or swapping the table. Without it a "blocking" test only stops the next
model, and the bad rows are already readable.

Rules of the platform:

- A new check starts as a monitor and can be promoted after a period without false alarms. A team cannot make a noisy
  check blocking on day one.
- A blocked publish has an owner and a deadline. The producer can release with a recorded override (who, why, until
  when), because stale data is sometimes worse than a known defect.
- Consumers learn through the **status of the table**: `ok`, `warn`, `stale`, `failed`, with the time and the reason.
  Lineage carries `upstream failed` to everything derived, and BI tools and pipelines read the status before showing or
  using a table.

## Deep dive 2: anomaly detection and noise control

Fixed rules first: a rule that states a business truth (`paid = sum of items`) beats any model. Anomaly detection is
for what nobody can write a threshold for: volume, null share, distribution drift, freshness of irregular feeds.

- Baseline per metric with weekly and monthly seasonality; a robust band (median and MAD) before anything more
  complex, because people must understand why it fired.
- At least a few weeks of history before alerting; a new table is silent, not red.
- A backfill or a known event is marked, so it does not become part of the baseline.
- Feedback buttons on the incident: true problem, expected, false alarm. False alarms widen the band or retire the
  check.

**With 500,000 executions a day, a false-positive rate of 0.1% is 500 false alarms.** So:

- Alerts are on **state changes**, not on every failed run (this repository does the same for SLOs, D111).
- One **incident per cause:** failures downstream of a failed table join its incident instead of opening new ones.
- Routing by ownership and criticality: page only for critical tables, a daily digest for the rest.
- A check that fires and is ignored for weeks is flagged to its owner and then muted, visibly.

## Product measures

| Measure | Definition | Why |
|---|---|---|
| Coverage | critical tables with owner, freshness and key checks | adoption where it matters, not the number of checks |
| Time to detect | from the bad load to the incident | the product's purpose |
| Detected by checks vs reported by people | share of incidents | the honest quality measure |
| Precision | incidents marked real / all | noise |
| Time to resolve | incident open to closed | whether routing works |
| Self-service | teams that added a check without the platform team | whether it is a product |
| Cost | scan spend per team and per check | keeps it affordable |

Vanity measure to avoid: the total number of checks.

**Rollout:** default checks from metadata for every table (freshness, volume, schema change) with no work from teams;
then the critical tables with their producers; then gates.

## Failure modes

| Failure | Effect | Handling |
|---|---|---|
| Quality service down | gates cannot decide | each gate declares fail-closed (money, regulatory) or fail-open with a recorded skip |
| Check did not run | looks like "no problems" | status is `unknown`, never `ok`; alert on missed executions |
| Check passes on an empty table | false green | row-count check by default (this happened here, D167) |
| Broken rule after a schema change | error, not failure | separate state, routed to the check owner |
| Lineage incomplete | downstream not warned | lineage from query logs and compiled SQL, not from hand-drawn graphs |
| Alert flood after a platform outage | everybody mutes | group by cause, send one incident |

## What exists tools cover, and what they leave open

| Tool | Gives | Leaves to the platform |
|---|---|---|
| dbt tests + Elementary | checks next to the model, history, anomaly tests | only dbt-built tables; blocking is model order, not publish control |
| Great Expectations | a rich rule library, validation in Python pipelines | registry, ownership, incidents, routing |
| Soda | a declarative check language across engines | gating, lineage-aware grouping, the status contract with consumers (partly commercial) |

The product is mostly what surrounds the check: ownership, publish control, status, incidents and cost.

## Rejected alternatives

| Alternative | Reason |
|---|---|
| A central team writes the checks | does not scale and the team does not know the data |
| Checks only as code inside pipelines | invisible to consumers, no common status, tables without pipelines uncovered |
| Copy data into a quality engine | cost, delay, and a second place with personal data |
| One quality score per table | hides which promise broke; status plus reason is actionable |
| Every check blocking | one noisy rule stops the company |

## Sources

- <https://bitol-io.github.io/open-data-contract-standard/latest/>
- <https://sre.google/sre-book/service-level-objectives/>
- <https://greatexpectations.io/>, <https://docs.soda.io/>
- <https://openlineage.io/docs/>
