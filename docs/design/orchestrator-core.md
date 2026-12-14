# Design: the core of an ETL orchestrator

A design exercise (#523): an orchestrator designed from scratch, the thing that runs pipelines, not the pipelines.
It is not a description of Airflow, although Airflow is a system of the same kind and much of the result looks like it;
the last section compares the two. The repository uses Airflow 3 with Cosmos; nothing here is built.

## Requirements

- Teams declare workflows as a graph of tasks with a schedule or data triggers.
- Every due run is created once; every ready task is started, and its outcome is recorded.
- A crashed scheduler or worker loses no work and leaves no task "running" forever.
- Retries, timeouts, backfill, priorities and concurrency limits are platform features.
- Many teams share one installation without one of them starving the others.
- An operator can answer "why has this task not started?".

**Non-goals:** exactly-once side effects (impossible to promise for arbitrary tasks), sub-second latency, running user
code inside the scheduler, long-running services.

## Numbers (assumed)

| Item | Value | Consequence |
|---|---|---|
| Workflows | 10,000, 20 tasks each on average | definitions are cached, not parsed per decision |
| Task runs | 1 M/day ≈ 12/s average | the average is not the problem |
| Peak | hourly and midnight schedules: 100,000 tasks due within 5 minutes ≈ 330/s | batching, pools and spreading of start times |
| Scheduling latency (ready → started) | p95 < 5 s, < 60 s at the peak | |
| State writes | ≈ 5 per task: 60/s average, 1,700/s peak | one relational database is enough |
| Running at once | 12/s × 5 min ≈ 3,600, peak 10,000 | workers scale out; heartbeats every 30 s ≈ 330/s at peak |
| History | 365 M task rows a year | partition by day, keep 90 days hot, archive the rest |

## Model

| Object | Key | Holds |
|---|---|---|
| Workflow version | (workflow, version) | the graph, immutable once published |
| Run | (workflow, logical interval) **unique** | state, version it runs, parameters |
| Task instance | (run, task) | state, attempt, priority, pool, lease owner and expiry |
| Attempt | (task instance, attempt) | start, end, exit, log location |

The unique key on a run is what makes "create the 02:00 run" safe to do twice. A run is pinned to a workflow version,
so a deploy in the middle of a run does not change its graph.

```
scheduled → queued → running → success
                        │  ├→ failed → up_for_retry → scheduled
                        │  └→ lost (lease expired) → up_for_retry | failed
upstream failed → upstream_failed        operator → cancelled
```

Who moves the states: the scheduler moves `scheduled → queued` and decides retries; a worker moves
`queued → running → success/failed` for the attempt it holds; the reaper moves `running → lost`; an operator cancels.
Every move is a compare-and-set (`UPDATE ... WHERE state = :from AND attempt = :attempt`), so a late or duplicate
message changes nothing.

## Components

```mermaid
flowchart LR
  dev[Workflow code] --> deploy[Parser / publisher] --> db[(Metadata DB<br/>PostgreSQL)]
  api[API and UI] <--> db
  sch1[Scheduler 1] <--> db
  sch2[Scheduler 2] <--> db
  ev[Event intake: table updated, file arrived] --> db
  w1[Worker pool A] -- claim, heartbeat, result --> tapi[Task API]
  w2[Worker pool B] -- claim, heartbeat, result --> tapi
  tapi <--> db
  w1 --> logs[(Object storage: logs)]
  reaper[Reaper] <--> db
```

- **Parser/publisher:** turns code into a serialized graph. User code never runs in the scheduler, so one broken
  import cannot stop scheduling for everyone.
- **Schedulers:** several identical ones; they create due runs, release tasks whose upstreams succeeded and enforce
  limits.
- **Task API:** workers talk HTTP to it and never to the database: connection count stays small, a worker sees only
  its own tasks, and workers can live in another network.
- **Workers pull** work when they have a free slot. Push needs the scheduler to know every worker's load; pull gives
  backpressure for free and survives a worker disappearing.

## Deep dive 1: finding due work with more than one scheduler

```sql
-- each scheduler, in one short transaction
select task_instance_id
from task_instance
where state = 'scheduled' and pool = :pool and run_after <= now()
order by priority desc, run_after
limit :free_slots
for update skip locked;
-- then: update those rows to 'queued'
```

`skip locked` lets schedulers take different rows without waiting for each other. A partial index on
`(pool, priority desc, run_after) where state = 'scheduled'` keeps the query independent of history size.

Concurrency limits need one more step: two schedulers counting "running in pool X" at the same moment both see a free
slot. The pool row is locked first (`for update` on the pool), which serialises decisions per pool only.

| Option | For | Against | Verdict |
|---|---|---|---|
| Row locks, all schedulers active | no extra system, scales out, failover is nothing | the database arbitrates; hot pools serialise | **chosen** |
| Leader election, one active scheduler | simple reasoning | failover gap, one process is the throughput ceiling; a paused leader that wakes needs fencing anyway | rejected |
| Partition workflows between schedulers | little lock contention | rebalancing and ownership to build | later, if locks become the limit |

**Where the database becomes the limit:** not the row count but lock waits on a few pool rows, connection count and
vacuum on a table that is updated five times per row. Answers, in order: partition history away from live rows, keep
live tables small, pool connections, split very hot pools, and only then shard by team (one database per group of
teams, which also limits the blast radius).

**The midnight peak** is mostly self-inflicted: spread schedules (a hash of the workflow id as an offset inside the
interval), and let the schedule state a deadline instead of a start minute where possible.

## Deep dive 2: lost workers and at-least-once execution

- A claim is a **lease**: `lease_owner`, `lease_expires_at`, `attempt`. The worker extends it with heartbeats.
- The **reaper** marks expired leases `lost` and lets the retry policy decide.
- A worker that was only partitioned from the network may still be running. So the guarantee is **at least once**, and
  two defences are needed:
  - **Fencing:** every report carries `attempt`; a report of an old attempt is rejected. The worker that cannot renew
    its lease stops its own task.
  - **Idempotent tasks:** the platform passes a stable key `(workflow, interval, task)` and the attempt number. Tasks
    write by partition overwrite, `MERGE` on a key, or a staging table swapped in one transaction. Fencing protects
    the orchestrator's state, not the warehouse the task writes to.
- Anything that must happen exactly once after a state change (an alert, a downstream event) is written to an
  **outbox** table in the same transaction and delivered from there, at least once, with a deduplication key.

Retries: exponential backoff with jitter, a maximum per task, and a difference between "the task failed" and "the
platform lost the task" (the second does not spend the user's retry budget, up to its own limit).

Timeouts: per attempt (kill and retry) and per run (alert). A run that misses its deadline alerts even when every task
is still "healthy".

## Time schedules and data triggers

- A time schedule creates a run for an **interval**; backfill is the same code with past intervals.
- A data trigger creates a run when the inputs have new data: producers publish `(asset, partition, version)` events
  to the intake, a run is due when all of a workflow's inputs cover the partition. Events are stored, so a trigger
  missed during an outage is found by comparing versions, not lost.
- Most platforms need both: data triggers for chains between teams, time for "report at 8:00".

**Backfill** runs in its own pool with a lower priority and a limit of parallel intervals, newest first by default, so
repairing last year does not delay today.

## Multi-tenancy

Quotas per team (running tasks, pool slots), fair share when saturated (weighted, not first come), separate worker
pools and service identities per team, secrets resolved at run time by the worker, never stored in the graph.

## Failure modes

| Failure | Effect | Handling |
|---|---|---|
| A scheduler dies mid-transaction | rows unlock, another takes them | nothing to do |
| All schedulers down | no new tasks, running ones finish | on return, create missed intervals according to each workflow's catch-up rule |
| Database fails over | writes stop for seconds; the last commits may be lost with async replication | synchronous replica for the metadata; workers retry reports |
| Worker dies | lease expires | reaper, retry |
| Task API overloaded by heartbeats | false "lost" tasks, retry storm | separate path for heartbeats, lease several intervals long, circuit breaker on mass expiry |
| A broken workflow floods the queue | others starve | quotas, per-workflow run limit, pause switch |
| Clock skew | early or late runs | all times from the database clock |
| Poison task crashes workers | pool drains | cap on lost attempts, then fail |

## Rejected alternatives

| Alternative | Reason |
|---|---|
| Durable execution (Temporal style: workflow code replayed from an event history) | very good for long business processes with waits and branches; for data pipelines it loses the visible graph, backfill over intervals and lineage, and requires deterministic code |
| Message broker as the source of truth for task state | two stores to keep consistent; a queue cannot answer "why not started" or re-order by priority. A broker may still carry wake-up signals |
| Cron plus queue | no dependencies, no run history, no backfill |
| Asset-first model only (declare datasets, derive tasks) | a good layer on top of this core; some work has no dataset (exports, maintenance) |
| Scheduler runs the tasks itself | one bad task takes scheduling down |

## Compared with Airflow

The first question to such a design is why not use Airflow. Checked against Airflow 3.4.0, most of the skeleton is the
same:

| This design | Airflow 3.4 |
|---|---|
| metadata database as the source of truth | the same |
| several active schedulers, `skip locked` | the same |
| one run per workflow and interval (unique key) | unique `(dag_id, logical_date)` |
| parser apart from the scheduler | DAG processor |
| workers report through a task API, not the database | task execution API |
| lease, heartbeat, fencing by attempt | heartbeat timeout; each try gets a new task instance id, a heartbeat is checked against host and pid |

What differs is mostly emphasis: here a team is a first-class object with quotas and fair share from the start, while
Airflow has pools and a multi-team mode that is off by default (since 3.2); and the outbox for side effects of a state
change is part of the core.

So the honest answer is: use Airflow. Writing an own core is justified only by a need it cannot meet, such as strict
isolation of many teams on one installation or a load beyond one metadata database.

## Sources

- <https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html>,
  <https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/scheduler.html>
- <https://docs.temporal.io/temporal>
- <https://docs.dagster.io/>
