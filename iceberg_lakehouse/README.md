# Iceberg: one table, one catalog, three engines

A local check of the design in [docs/design/iceberg-lakehouse.md](../docs/design/iceberg-lakehouse.md) (#526): the Olist
order items as one Apache Iceberg v2 table in an S3-compatible store, with Apache Polaris as the REST catalog. Spark
writes it; Trino and ClickHouse read it after every change. Row count and `sum(price)` are compared each time.

```bash
uv run python -m iceberg_lakehouse.spike --csv-dir <folder with the Olist CSVs>   # ~10 min, from empty storage
```

It needs Docker with about 5 GB free. `--keep` leaves the containers running; ports are bound to 127.0.0.1 and the
passwords are throwaway values. It is a spike run by hand, not a CI job.

| Piece | Version |
|---|---|
| Apache Polaris (REST catalog, grants, vended credentials) | 1.9.1 |
| RustFS (S3 store with STS) | 1.0.0-alpha.81 |
| Spark + Iceberg runtime | 3.5.10 + 1.12.0 |
| Trino | 470 |
| ClickHouse | 26.3 |

Trino and ClickHouse are not the newest releases on purpose: newer images need a newer CPU than the machine this ran
on (ClickHouse 26.9 stops with `Illegal instruction`; for Trino see D136).

## Result (2026-12-14, `results.json`)

The load matched the CSV in all three engines: 112,650 rows, 13,591,643.70.

| Operation | Spark | Trino | ClickHouse |
|---|---|---|---|
| Read a partitioned table | works | works | works |
| `ADD COLUMN`, old columns | works | works | works |
| `ADD COLUMN`, `count(new column)` | works | works | **fails** on files written before the column; works with `optimize_functions_to_subcolumns = 0` |
| Partition evolution (month, then month + `bucket(4)`) | works | reads | reads |
| Merge-on-read `DELETE` | works (21 delete files) | reads them | reads them |
| `DELETE` | works | works; Spark and ClickHouse read the result | not tried (read-only principal) |
| Time travel | | works | works (`iceberg_snapshot_id`) |
| Compaction (`rewrite_data_files`) | works, **differs**, see below | reads | reads |
| `expire_snapshots`, then time travel to it | works | fails: snapshot unknown (expected) | fails: snapshot unknown (expected) |

Access, with no static storage key in any engine:

| Check | Result |
|---|---|
| All three engines read with credentials vended by Polaris | works |
| ClickHouse principal (read on `sales` only) tries `INSERT` | refused by the **store**: `Access Denied` on the data file |
| ClickHouse principal reads `restricted` | the table does not exist for it (`UNKNOWN_TABLE`) |
| Keys vended for `sales.order_items`, used directly on the store: read a data file of that table | works |
| The same keys, a data file of `restricted` | `403 Forbidden` |
| The same keys, listing a prefix (also their own) | `AccessDenied` |

## What differed from the design

- **Compaction does not remove delete files.** After `rewrite_data_files` rewrote every file with deletes, 21 delete
  files were still in the table metadata. A second pass with `remove-dangling-deletes` took them to 0.
- **Compaction after a partition change rewrites into the new spec.** 26 data files became 175: month × `bucket(4)` on
  a small table. Old data is left alone by the partition change itself, not by the next rewrite.
- **A read-only principal gets read-only storage keys**, so the storage layer of the design holds without any rule in
  the engine.
- **ClickHouse's reading of an evolved schema has a gap** that the row count does not show: only a query on the new
  column finds it. Readers need a test per format feature, not only a row-count comparison.
