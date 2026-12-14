# Design: the data platform on premises in a new jurisdiction

A design exercise (#525), after the lakehouse (#522): the same stack for a regulated company that must keep data in the
country and may not use managed cloud services. Nothing here is deployed; figures are assumptions for the exercise,
not vendor sizing.

## Requirements

- Data, backups, keys and logs with personal data stay in the country, on two sites.
- The same platform for every jurisdiction: one codebase, differences in configuration only.
- Installable and upgradable without internet access.
- Loss of one server is invisible; loss of one site is survivable.
- Every access to data is attributable to a person or a service and is reviewable.
- Deletion requests reach every copy within 30 days, backups included.

**Non-goals:** active-active across sites, elastic scale in minutes, rebuilding every managed service feature.

## Numbers (assumed, a first jurisdiction)

| Item | Value | Sizing |
|---|---|---|
| Data after compression | 50 TB now, +40% a year | ≈ 140 TB in 3 years |
| Object storage, raw capacity | 140 TB × 1.5 (erasure coding 4+2) × 1.2 (snapshots, temp) / 0.7 (fill limit) ≈ 360 TB per site | 8 nodes × 12 × 4 TB = 384 TB |
| Interactive queries | peak 2/s, ≤ 50 GB scanned, p95 < 15 s | Trino: 6 workers, 32 cores, 256 GB |
| Batch | 5 TB read a night in a 4-hour window ≈ 350 MB/s | Spark: 5 workers cover it with a wide margin |
| Serving | 30 queries/s, p95 < 1 s | ClickHouse: 2 replicas, local NVMe |
| Metadata services | catalog, orchestrator, identity | 3 nodes for Kubernetes control plane, database replicas spread |

Buy for 18-24 months, not for 3 years: lead time for hardware (assume 8-12 weeks) sets the headroom, so capacity is
reviewed monthly and ordering starts at 60% full.

## What replaces each cloud service

| Cloud service | On premises | Note |
|---|---|---|
| Object storage | Ceph with the S3 gateway (RGW), or a storage appliance | the largest operational skill to hire |
| Managed Kubernetes | kubeadm or a distribution with offline install | stateful services pinned to dedicated nodes |
| Catalog | Apache Polaris on PostgreSQL | REST protocol, as in #522 |
| Warehouse / query | Trino, ClickHouse (ClickHouse Keeper for replication) | |
| Spark service | Spark on Kubernetes through the Spark operator | ephemeral executors |
| Orchestrator | Airflow with the Kubernetes executor | |
| Secrets and keys | Vault (or OpenBao) with keys in a hardware security module | the unseal procedure is a written, rehearsed process |
| Identity | Keycloak federated with the company directory | groups drive roles in every engine |
| Monitoring and logs | Prometheus, Grafana, Loki or OpenSearch, OpenTelemetry | alerting must work when the platform is down: a separate small cluster |
| Registry and packages | Harbor, an internal mirror of Python and Java packages, a git server | the only source in the offline zone |
| Managed backups | database WAL archiving, object replication, offline copies | |

## Components and zones

```mermaid
flowchart TB
  subgraph SiteA[Site A, primary]
    subgraph edge[Access zone]
      gw[Gateway, SSO, BI]
    end
    subgraph plat[Platform zone]
      k8s[Kubernetes: Trino, Spark, Airflow, catalog, quality]
      ch[(ClickHouse)]
    end
    subgraph data[Data zone]
      s3[(Object storage)]
      db[(PostgreSQL: catalog, orchestrator)]
      kms[Vault + HSM]
    end
  end
  subgraph SiteB[Site B, standby]
    s3b[(Object storage)]
    dbb[(PostgreSQL replica)]
  end
  src[Source systems] --> plat
  users[Users] --> gw --> plat
  plat --> data
  s3 -. async replication .-> s3b
  db -. streaming replication .-> dbb
  transfer[Release transfer: signed artifacts] --> plat
```

Network: users reach only the access zone; engines reach data; nothing in the data zone starts connections outwards;
no route to the internet. TLS everywhere, including between services.

## Deep dive 1: two sites, RPO and RTO

| Data | Replication | RPO | Restore |
|---|---|---|---|
| Object storage | asynchronous multisite | ≤ 15 min | switch endpoint |
| Catalog database | streaming replication + WAL archive | seconds | promote replica |
| Orchestrator database | the same | seconds | promote, rerun intervals |
| ClickHouse | rebuildable from Iceberg | n/a | reload hot marts |
| Keys | Vault replication and offline shares | 0 | rehearsed unseal |

Target: **RPO 15 minutes, RTO 4 hours.**

The trap of a lakehouse: the **catalog and the files are replicated by different mechanisms**. The replica catalog can
point to a metadata file that the replica storage does not have yet. Answers:

- After a failover, check each table's current metadata and all files of its current snapshot; move the pointer back to
  the newest complete snapshot.
- Keep snapshots (7 days) well beyond replication lag, and do not let orphan removal run on the standby.
- Table metadata holds absolute paths: the storage must have the **same bucket and path names on both sites**, behind a
  name that can be switched, or every table needs rewriting.
- Recovery reruns the pipelines from the last complete interval, which idempotent tasks make safe (#523).

Replication is not a backup: a wrong `DELETE` or ransomware replicates too. So a third copy: object versioning with a
retention lock, database backups on separate media, and a **restore drill every quarter** with the measured time written
down. The standby site is run by people who have actually done the switch.

## Deep dive 2: one platform for many jurisdictions, without internet

**Repository layout**

```
platform/        Helm charts, operators, jobs: identical everywhere
sites/<code>/    values only: sizes, hostnames, retention, legal switches
releases/        a manifest of image digests and chart versions
```

- A release is a **bundle**: images, charts, packages and their signatures, built in the central CI, scanned there,
  carried across the boundary by the approved transfer process, verified by signature before loading into the site's
  registry. A site runs only what its registry holds.
- Each site pulls desired state from its own git mirror (GitOps), so what runs is what is written, and drift is visible.
- Upgrades go lab → one low-risk site → the rest, with one version of difference allowed at most. Metadata schema
  migrations are forward-compatible for one version so a rollback is possible.
- Table format and engine features are raised per site only after every engine there supports them.

**What may cross the border**

| Outwards (site → centre) | Inwards (centre → site) |
|---|---|
| health metrics and capacity figures without personal data | releases |
| defect reports after review | rule packs, default quality checks |
| aggregated business figures, if the law and a documented release check allow | nothing that changes data |

Logs often contain personal data (query text with literals, error rows), so they stay; only counters leave. Support
engineers of the centre have no standing access: access is requested, approved locally, recorded and expires.

## Security and audit

- **Identity:** one person, one account from the directory; service accounts per job; no shared admin passwords; break
  glass accounts sealed and alarmed.
- **Authorisation:** roles in the catalog and engines from directory groups, restricted columns in separate tables
  (#522); access reviewed quarterly from an exported report.
- **Encryption:** disks and objects at rest, keys per data domain, rotation.
- **Audit:** queries from each engine and admin actions into an append-only store with its own retention.
- **Erasure:** delete, rewrite files, expire snapshots, reload ClickHouse; on the standby through replication; in
  backups by keeping retention short or destroying a per-person key (crypto-shredding, only if designed in from the
  start). Restoring a backup must replay the erasure list before the data is opened.

## Failure modes

| Failure | Effect | Handling |
|---|---|---|
| Disk or node lost | none for readers | erasure coding, rebuild; alert on remaining redundancy |
| Rack or switch lost | part of the cluster gone | failure domain = rack; 4+2 needs at least 6 of them, with fewer racks use 3 copies or accept host-level domains |
| Site lost | switch to standby | runbook, RTO 4 h |
| Storage nearly full | writes stop | alert at 60/70/80%, lower snapshot retention, order hardware early |
| Vault sealed after a restart | nothing can start | unseal holders on call, documented |
| Certificate expired offline | everything fails at once | internal CA, automated renewal, expiry alerts |
| Upgrade fails at a site | platform partly down | roll back the release manifest |
| The one Ceph expert leaves | slow death | two trained people minimum, or buy supported storage |

## Rejected alternatives

| Alternative | Reason |
|---|---|
| HDFS | couples storage and compute, a second access model, weaker fit for the S3-based engines |
| Active-active sites | complex conflict handling for analytics that tolerates hours of RTO |
| A separate hand-built platform per country | every fix made N times, sites drift |
| A central platform with data copied out | the law forbids it |
| Running storage inside the same Kubernetes as compute | one failure or upgrade takes both |
| Appliance for everything from one vendor | fast to start; kept as an option for storage only, where the skill gap is largest |

## Order of work

1. Legal and security requirements in writing: what is personal data, retention, what may leave.
2. Identity, network zones, registry and the transfer process: everything else depends on them.
3. Storage, catalog, one engine, one pipeline end to end.
4. Restore and failover drill before real data.
5. Further engines and teams.

## Sources

- <https://kubernetes.io/docs/setup/production-environment/>
- <https://trino.io/docs/current/installation/kubernetes.html>
- <https://spark.apache.org/docs/latest/running-on-kubernetes.html>
- <https://clickhouse.com/docs/architecture/replication>
- <https://docs.ceph.com/en/latest/radosgw/>
