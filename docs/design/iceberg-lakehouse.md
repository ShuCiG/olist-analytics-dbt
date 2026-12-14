# Design: lakehouse on Iceberg with multi-engine access

A design exercise (#522). One copy of the data in object storage, in Apache Iceberg, used by Spark, Trino and
ClickHouse. The repository today runs Trino over Delta tables (D136); this document covers the table format choice and
what changes when three engines share the files. Nothing here is deployed; a local hands-on check with Spark, Trino and
ClickHouse is in [`iceberg_lakehouse/`](../../iceberg_lakehouse/README.md) (#526), and its findings are marked "spike"
below.

Engine facts were read from the documentation in December 2026 (Iceberg 1.12, Trino 484, ClickHouse). Engine support
changes quickly: check the version before relying on a line of the tables below.

## Requirements

- Batch ETL, a small number of near-real-time feeds, interactive SQL for analysts, low-latency serving for dashboards
  and applications.
- One copy of each table. No engine-private copy except a serving cache that can be rebuilt.
- A committed write is visible to every engine; a failed write is visible to none.
- Schema and partitioning can change without rewriting history.
- Personal data is restricted the same way whichever engine reads it.
- Deletion of one person's data completes within 30 days, including old snapshots.

**Non-goals:** OLTP, millisecond point lookups, multi-region active-active, streaming with seconds of latency.

## Numbers (assumed)

| Item | Value | Consequence |
|---|---|---|
| New data | 1 TB/day compressed Parquet | 13 months ≈ 400 TB |
| Tables | 1,000, of them 50 fed by streaming | maintenance must be automatic and prioritised |
| Live files at a 512 MB target | ≈ 800,000 (≈ 2,000 new per day) | metadata stays small if files are compacted |
| Streaming commits | 50 tables × every 60 s = 72,000/day, under 1/s on average | little load for the catalog, many snapshots per table |
| Streaming file size | 200 GB/day over ≈ 1.15 M files (16 per commit) ≈ 170 KB | compaction is mandatory, not tuning |
| Interactive (Trino) | peak 5 queries/s, p95 < 15 s | 10 workers × 1 GB/s scan ≈ 150 GB per query at most |
| Serving (ClickHouse) | 100 queries/s, p95 < 1 s | native tables, not reads from Iceberg |
| Freshness | 5 minutes for streaming tables, daily for the rest | |

## Components

```mermaid
flowchart LR
  src[Sources: files, CDC, events] --> spark[Spark: ingest, transform, maintenance]
  spark -- write data files --> s3[(Object storage)]
  spark -- commit --> cat[REST catalog<br/>Apache Polaris]
  trino[Trino: interactive SQL, marts] -- load table, commit --> cat
  trino <--> s3
  ch[ClickHouse: serving] -- load table --> cat
  ch -- read --> s3
  s3 -. refresh hot marts .-> mt[(ClickHouse MergeTree<br/>rebuildable cache)]
  idp[Identity provider] --> cat
  idp --> trino
  idp --> ch
  cat -. short-lived storage credentials .-> spark
  cat -. short-lived storage credentials .-> trino
  sched[Scheduler] --> spark
```

| Component | Role | Writes tables |
|---|---|---|
| Spark | ingestion, heavy transforms, all table maintenance | yes: raw and intermediate layers |
| Trino | analysts' SQL, SQL transforms (dbt) | yes: marts only |
| ClickHouse | serving: MergeTree copies of hot marts, ad-hoc reads of Iceberg | no |
| Catalog | the single owner of commits and of the table list | |
| Object storage | data, delete and metadata files | |

Rule: **one writing engine per table**. Iceberg allows several, but their defaults and feature support differ, and the
cost of one owner is small.

## Catalog

| Option | Good | Bad | Verdict |
|---|---|---|---|
| Hive Metastore | already used here; every engine knows it | Thrift, a database behind it, table-level pointer swap only, no credential vending | keep for existing Delta, not for new Iceberg |
| REST catalog (protocol) | one HTTP API for all engines; server checks the commit; can issue storage credentials and multi-table commits | a service to run and keep highly available | **chosen** |
| Nessie | branches and tags over the whole catalog | another concept for users; needed only if branch-and-merge of many tables is a requirement | rejected for now |
| Cloud catalog (Glue and similar) | no operations | ties the design to one cloud; the on-prem variant (#525) needs another | rejected |

REST is a protocol, not a product. Apache Polaris is the chosen implementation; Nessie, Lakekeeper and cloud catalogs
speak the same protocol, so the choice can be revisited without touching the engines.

**Who owns commits:** the catalog. A writer never renames files to publish data; it asks the catalog to move the table
from one metadata file to the next, and the catalog accepts or refuses.

## How an Iceberg table is laid out

```
catalog pointer → metadata.json (schemas, partition specs, sort orders, snapshots)
                    → snapshot → manifest list (one per snapshot, partition ranges per manifest)
                                   → manifests (file list with per-column min/max and counts)
                                        → data files (Parquet) and delete files
```

- A reader plans from metadata, never by listing directories. Pruning happens twice: whole manifests by partition
  range, then files by column statistics.
- **Hidden partitioning:** the table stores the transform (`month(purchased_at)`), so queries filter on the column and
  cannot forget a partition column.
- **Partition evolution:** a new spec applies to new data; old files keep the old one and stay queryable.
- **Schema evolution** is by field id, so renaming or dropping a column rewrites nothing. Type changes are widening
  only.

### Format version: 2

| | v2 | v3 |
|---|---|---|
| Row-level deletes | position and equality delete files | deletion vectors (one bitmap per data file) |
| Extras | | row lineage, default values, `variant`, nanosecond timestamps |
| Trino | supported | experimental |
| ClickHouse | supported | reads deletion vectors |

v3 is the better design for deletes, but one of the three engines marks it experimental. A table upgrade is a metadata
change and cannot be undone, so the platform starts on v2 and upgrades table by table once all readers support v3.

### Row-level deletes: copy-on-write or merge-on-read

| | Copy-on-write | Merge-on-read |
|---|---|---|
| A delete or update | rewrites every touched data file | writes a small delete file |
| Write cost | high | low |
| Read cost | none extra | the reader applies deletes until compaction |
| Use for | marts, batch updates, erasure | streaming upserts (CDC) |

## Deep dive 1: concurrent writes, streaming and compaction

A commit is optimistic:

1. The writer reads the current metadata, writes data files and new manifests.
2. It asks the catalog to commit, stating its requirements (the branch still points to snapshot X) and its updates (add
   this snapshot).
3. If another commit got there first, the requirement fails (HTTP 409). The writer re-reads, checks that the other
   change does not conflict with its own, and retries with the same data files.

Two appends never conflict in substance; they only retry. A rewrite conflicts when the files it read were changed
meanwhile: compaction and a `DELETE` or CDC upsert on the same partition is the usual pair.

For the 50 streaming tables:

- One writer per table; commit every 60 seconds, not per micro-batch of a few seconds.
- Partition by day of event time, so compaction of closed hours does not meet the open one.
- Compact hourly behind the write edge, with partial progress on, so one conflicting file group does not discard an
  hour of work.
- Delete files of CDC tables are merged first: read cost grows with their number.
- A commit whose outcome is unknown (timeout, 5xx) is checked against table history before any retry, otherwise the
  batch is written twice. The engine must not delete the files of a commit in that state.

## Deep dive 2: access control when three engines read the same files

Whoever can read the bucket can read every column. Table formats have no row or column security, and each engine
enforces only its own rules. So the control is layered:

1. **Storage:** no user and no engine has standing access to the data bucket. The catalog issues short-lived
   credentials scoped to one table's location (Trino: `iceberg.rest-catalog.vended-credentials-enabled`).
2. **Catalog:** roles per namespace and table. This is the only rule all three engines share, so it carries the
   decisions that must not be bypassed.
3. **Engine:** column masks and row filters for people who use that engine (Trino access control, ClickHouse grants and
   row policies).
4. **Data model:** because rule 3 does not follow the files, restricted columns live in **separate tables** keyed by a
   surrogate id, in a namespace only a few roles can load. Table-level control then protects them everywhere.

Consequences: analysts get Trino and ClickHouse, not a free Spark session on restricted data; service identities are per
engine and per job; reads are audited at the catalog (who loaded which table) and in each engine (which query).

**Spike:** Spark 3.5, Trino 470 and ClickHouse 26.3 all read through credentials vended by Polaris, with no static key
in any engine; a principal with read-only grants got read-only keys (its insert was refused by the store), and keys vended
for one table could not read a file of another. An engine that
needs static keys must get keys limited to the namespaces it may read, which weakens layer 1.

## Maintenance

Run by the platform, not by table owners, as scheduled Spark jobs driven by a per-table policy.

| Job | Procedure | Setting here | Note |
|---|---|---|---|
| Compact data files | `rewrite_data_files` | hourly for streaming, daily otherwise; 512 MB target | pick tables by small-file count; after a partition change it rewrites into the new spec (spike: 26 files became 175) |
| Merge delete files | data rewrite with `remove-dangling-deletes` | daily for CDC tables | spike: a plain rewrite left all 21 delete files in the metadata |
| Rewrite manifests | `rewrite_manifests` | weekly, or when planning time grows | |
| Expire snapshots | `expire_snapshots` | keep 7 days | this is what really removes deleted rows' files |
| Remove orphan files | `remove_orphan_files` | older than 7 days, weekly | a threshold shorter than the longest write deletes files of a job still running |
| Trim metadata files | table properties `write.metadata.delete-after-commit.enabled`, `previous-versions-max` | on, 100 | off by default |

**Erasure:** delete the rows, rewrite the affected files (a delete file alone keeps the values on disk), expire
snapshots, remove orphans. 7 days of retention plus a daily run fits the 30-day limit with room for failures.

## Which engine does what

| Capability | Spark | Trino 484 | ClickHouse |
|---|---|---|---|
| Read, partition pruning | yes | yes | yes |
| Append | yes | yes | yes (behind settings, not used here) |
| Delete, update, merge | yes | yes (v2) | delete and update on Parquet, beta path, not used here |
| Schema and partition evolution | yes | yes | reads evolved tables; spike: 26.3 fails `count(new_column)` on old files unless `optimize_functions_to_subcolumns = 0` |
| Time travel | yes | yes | yes |
| Maintenance | all procedures | `optimize`, `expire_snapshots`, `remove_orphan_files`, `optimize_manifests` | manifest compaction only, experimental |
| REST catalog | yes | yes | `DataLakeCatalog` database; needs a setting before 26.12 |

## Iceberg, Delta or Hudi

- **Iceberg** when several engines from different vendors must read and write: open specification, a catalog protocol,
  hidden partitioning.
- **Delta** when Spark or Databricks is the centre: the deepest support there, liquid clustering, one vendor's
  roadmap. Deletion vectors are mature.
- **Hudi** when the main workload is frequent upserts by key from CDC: record-level indexes and built-in table
  services, at the price of more knobs and thinner support in query engines.

Here the requirement is three engines on one copy, so Iceberg. Existing Delta tables stay where they are; converting
them is a separate decision with no benefit until a second engine needs to write them.

## Failure modes

| Failure | Effect | Handling |
|---|---|---|
| Catalog down | no reads of new plans, no commits | run it in several instances over a highly available database; writers retry with backoff |
| Catalog database lost | tables unreachable although files exist | point-in-time backups; a table can be re-registered from its newest metadata file |
| Writer dies before commit | files nobody references | orphan removal |
| Commit state unknown | risk of double write or of deleting live files | check history; idempotent batch id in snapshot properties |
| Compaction starved by streaming updates | reads slow down, planning grows | alert on small files and delete files per table; partial progress; partition away from the write edge |
| Orphan removal too aggressive | running job loses files, table corrupt | 7-day threshold, never shorter than the longest job; object versioning on the bucket |
| Object storage throttles | slow scans and commits | larger files, fewer requests; Iceberg object-storage file layout to spread prefixes |
| One engine lags a format feature | that engine fails or reads wrong data | format version and table features are a platform setting, raised only after all readers are tested |

## Rejected alternatives

| Alternative | Reason |
|---|---|
| Each engine keeps its own copy (load into each) | three copies to keep consistent and to erase from |
| ClickHouse reads Iceberg for serving | object storage latency and planning per query miss 1 s at 100 queries/s |
| Trino does all transforms, no Spark | maintenance procedures and large rewrites are Spark's strength |
| Several writers on any table | feature mismatches between engines surface as corrupted expectations, not as errors |
| Directory-style Hive tables | no atomic commit, listing instead of metadata, partition columns leak into queries |

## Sources

- <https://iceberg.apache.org/spec/>, <https://iceberg.apache.org/docs/latest/maintenance/>,
  <https://iceberg.apache.org/docs/latest/spark-procedures/>
- <https://trino.io/docs/current/connector/iceberg.html>,
  <https://trino.io/docs/current/object-storage/metastores.html>
- <https://clickhouse.com/docs/use-cases/data-lake/rest-catalog>,
  <https://clickhouse.com/docs/reference/engines/table-engines/integrations/iceberg>
