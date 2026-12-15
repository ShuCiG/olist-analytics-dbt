"""Load Olist CSVs from Kaggle into schema/dataset `raw` (`--dataset`) with dlt.

Destination: DuckDB (default, local dev), BigQuery (`--destination bigquery`),
Databricks (`--destination databricks`) or Snowflake (`--destination snowflake`).
BigQuery auth = Application Default Credentials (GOOGLE_APPLICATION_CREDENTIALS).
Databricks auth = DATABRICKS_HOST, DATABRICKS_HTTP_PATH (SQL warehouse) and either
DATABRICKS_TOKEN (personal access token) or DATABRICKS_CLIENT_ID +
DATABRICKS_CLIENT_SECRET (service principal, CI); tables go to catalog
DATABRICKS_CATALOG (default `olist`).
Snowflake auth = key pair: SNOWFLAKE_ACCOUNT (`<org>-<account>`), SNOWFLAKE_USER
(default `OLIST_SVC`) and SNOWFLAKE_PRIVATE_KEY_PATH (PEM file; CI writes its
secret to one); database / warehouse / role default to the
objects in infra/snowflake (SNOWFLAKE_DATABASE, _WAREHOUSE, _ROLE). dlt uppercases
identifiers there (RAW.ORDERS); dbt's unquoted names resolve to them.

All source columns are loaded as strings: the raw layer mirrors the source exactly
(e.g. zip prefixes keep leading zeros). Typing happens in dbt staging.
The category translation file is a dbt seed, not loaded here.

Simulated arrival in monthly chunks (the Kaggle export is a static 2016-2018 dump):
- Order tables (orders + their items, payments, reviews) load by purchase month,
  `merge` on primary keys. The last loaded month is kept in dlt state, so each run
  loads only months after it, up to `--until YYYY-MM` (default: everything), or
  just the next month that has orders (`--next`: the scheduled Airflow "feed";
  once the dump is used up it loads no orders). When the cursor shows no new month
  in the dump, any mode but `--full-refresh` skips the load and only reads the
  status: an idle hourly run or a deploy then costs one warehouse query (plus the
  state read on a fresh runner) instead of a dozen. The local cursor is trusted only
  while the destination's raw orders end in the same month: a new, deleted or
  replaced DuckDB file (or a dropped dataset) resets it from the destination.
- Reference tables (customers, products, sellers, geolocation) are full snapshots,
  `replace` on every run. A file that is empty, or has more than 10 % fewer rows than
  raw holds, stops the load before anything is written (a cut-off export; #478); a
  source that really shrank needs one `--full-refresh`.
- Brazilian national holidays (REST, ingestion/holidays_feed.py, #348): one table
  `holidays`, `merge` on the date, loaded for the years raw lacks (2016 to next year).
  A normal run makes no request. The feed is fetched and checked in full before the first
  write; BrasilAPI first, Nager.Date as fallback; both down = the run fails.
- Daily weather per state (REST, ingestion/weather_feed.py, #349): one table `weather_daily`,
  `merge` on (state, weather_date), from the first purchase to 210 days after the last one
  (capped at the archive's last day). Loads only the days after the last loaded one; same
  all-or-nothing rule as the holidays, no fallback source.
- Daily BRL per USD rate (REST, ingestion/fx_feed.py, #351): one table `fx_rates_daily`, `merge` on
  `rate_date`, from 10 days before the first purchase to today. The one feed that changes daily: every
  run asks for the last 7 days (and the days raw lacks) and writes only new or changed rates; BCB PTAX
  first, Frankfurter as fallback, both down = the run fails.
- Every row gets `_loaded_at` (UTC, one value per run): the cursor for incremental
  dbt models and the field for `dbt source freshness`. An order and its items,
  payments and reviews always load in the same chunk, so they share it.
- On BigQuery the order tables are partitioned by day of `_loaded_at`, so an
  incremental dbt run reads only the partitions since its cursor (D70). dlt sets
  partitioning only when it creates a table; existing tables are migrated by hand.
- People with a deletion request (table `OLIST_DELETION_REQUESTS`, default
  `pii_keys.deletion_requests`, D105) are left out of every load: their customer
  rows, their orders and the orders' items, payments and reviews: once dbt's
  `apply_deletion_requests` has applied the request to this raw dataset (its
  `deletion_log`); a pending request's person still loads. Without the request
  table everyone loads, except where the log holds an applied request or on the
  destinations `OLIST_DELETION_REQUESTS_REQUIRED` names (comma-separated): there
  the load fails before writing anything.
- After the dump (D112): with `--synthetic-every-hours H`, `--next` on a used-up
  dump serves a generated month (ingestion/synthetic.py) once the last load of
  orders is at least H hours old; the runs in between skip the load as before.
  `--synthetic-every-hours H --until YYYY-MM` generates every month up to it at once.
  `--synthetic-max-months N` ends the feed N months after the dump (D116): `--next`
  at the end loads nothing more, `--until` past it is refused.
  Raw orders carry `_is_synthetic` (false for the dump's rows). Once the cursor is
  past the dump, every load keeps the generated customers and sellers of the loaded
  months in the reference snapshots, with or without the flag.

Examples:
    python ingestion/pipeline.py --until 2017-06   # first chunk: up to June 2017
    python ingestion/pipeline.py --until 2017-07   # loads July 2017 only
    python ingestion/pipeline.py --next            # loads August 2017 only
    python ingestion/pipeline.py                   # loads the rest
    python ingestion/pipeline.py --full-refresh    # drop tables + state, reload

A new column in a source file is stored in raw (dlt's default schema contract,
`evolve`); staging lists its columns, so nothing above raw changes until a PR adds
it. The run reports such columns as `new_columns` for the SCHEMA email (D61). A column
missing from a source file stays in raw and gets nulls; every load reports it as
`removed_columns` until the file has it again or the column is dropped.

Airflow (airflow/dags/olist_elt.py) passes `--duckdb-path` / `--dataset` to keep its
runs apart from local dev and prod. The last output line is the feed status as JSON
(`orders_loaded`, `orders_total`, `last_order_at`, `last_loaded_at`, `new_columns`,
`removed_columns`):
Airflow reads it to skip dbt when nothing is new and for the email reports, CD for
the SCHEMA email.
"""

import argparse
import csv
import functools
import hashlib
import json
import os
import re
import sys
import warnings
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import dlt
import kagglehub
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
from dlt.common.configuration.specs import GcpServiceAccountCredentials
from dlt.common.pipeline import LoadInfo
from dlt.common.schema import Schema
from dlt.destinations.adapters import bigquery_adapter
from dlt.destinations.exceptions import DatabaseUndefinedRelation

# Run as a script (Airflow, CI) or imported as ingestion.pipeline (tests)
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import fx_feed
import holidays_feed
import synthetic
import weather_feed

from observability import logs, tracing

log = logs.get_logger()
ROOT = Path(__file__).resolve().parents[1]
DUCKDB_PATH = ROOT / "data" / "olist.duckdb"
# Review labels (sentiment, topic, English translation): CSV batches kept in the repo,
# not part of the dump (ingestion/review_labels/, D92)
LABELS_DIR = ROOT / "ingestion" / "review_labels" / "labels"
# Labels for reviews that arrive later (classify_api.py): at most this many new texts per run
LABEL_MAX_TEXTS = int(os.environ.get("OLIST_LABEL_MAX_TEXTS", "500"))
# Holidays: loaded for every year from the first order year to next year (#348)
HOLIDAYS_FIRST_YEAR = 2016
HOLIDAY_COLUMNS = ["holiday_date", "holiday_name", "holiday_type", "holiday_year", "source"]
# Weather (#349): per state and day from the first purchase to this many days after the last one
# (the slowest delivery of the dump took 210 days), never past what the archive has
WEATHER_TAIL_DAYS = 210
WEATHER_COLUMNS = ["state", "weather_date", "precipitation_mm", "temperature_c"]
# FX rates (#351): daily BRL per USD from this many days before the first purchase (a weekend purchase
# carries the last business day's rate) to today; the last days are asked again on every run (corrections)
FX_LEAD_DAYS = 10
# Purchase years the weather/FX ranges start or end from; Olist's are 2016-2020, the archives start well before 2000
FEED_FIRST_YEAR = 2000
FEED_LAST_YEAR = 2100
FX_TRAILING_DAYS = 7
FX_COLUMNS = ["rate_date", "brl_per_usd", "source"]
KAGGLE_DATASET = "olistbr/brazilian-ecommerce"
GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "olist-analytics-dbt-472315")
BQ_LOCATION = "EU"
DESTINATIONS = ("duckdb", "bigquery", "databricks", "snowflake")
DATABRICKS_CATALOG = os.environ.get("DATABRICKS_CATALOG", "olist")
STATE_KEY = "orders_loaded_until"  # last loaded purchase month, "YYYY-MM"
SYNTHETIC_VERSION_KEY = "synthetic_version"  # generator version of the loaded generated months
# Olist purchase time, "2017-10-02 10:56:33" (optionally ISO "T", fractions)
TIMESTAMP = r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d+)?"

# The BigQuery client suggests the Storage API for fast reads; dlt here only writes
warnings.filterwarnings("ignore", message="Cannot create BigQuery Storage client")

# Reference tables: dlt table name -> source file
REFERENCE_TABLES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
}

# A reference file under this share of the rows raw holds is taken for a cut-off one (#478)
REFERENCE_FLOOR = 0.9

# Order tables: dlt table name -> (source file, primary key). `orders` is the driver.
ORDER_TABLES = {
    "orders": ("olist_orders_dataset.csv", ["order_id"]),
    "order_items": ("olist_order_items_dataset.csv", ["order_id", "order_item_id"]),
    "order_payments": ("olist_order_payments_dataset.csv", ["order_id", "payment_sequential"]),
    "order_reviews": ("olist_order_reviews_dataset.csv", ["review_id", "order_id"]),
}
# Added to raw orders by the loader, not in the source files: true on generated orders
SYNTHETIC_FLAG = "_is_synthetic"
LOADER_COLUMNS = {"_loaded_at", SYNTHETIC_FLAG}
# A run this much before the interval is up still counts as due: the hourly schedule
# starts a few minutes late or early, and a strict check would slip an hour a day
SYNTHETIC_SLACK = timedelta(minutes=30)


def csv_header(path: Path) -> list[str]:
    with path.open(newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


def read_csv_as_strings(path: Path) -> pa.Table:
    header = csv_header(path)
    return pacsv.read_csv(
        path,
        # Review texts hold line breaks: without this a quoted field that spans two read
        # blocks (a dump over ~1 MB per block, e.g. the scaled one of #250) fails to parse
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(
            column_types={name: pa.string() for name in header},
            strings_can_be_null=True,
        ),
    )


def csv_blocks(
    path: Path, columns: list[str] | None = None, block_size: int = 64 << 20
) -> Iterator[pa.Table]:
    """The file as tables of strings, one per read block (64 MB), only `columns` if given.

    The loader filters every block down to the chunk's rows, so a dump never sits in
    memory whole: at 100x (10M orders, #250) `read_csv_as_strings` ran out of memory.
    """
    reader = pacsv.open_csv(
        path,
        read_options=pacsv.ReadOptions(block_size=block_size),
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(
            column_types={name: pa.string() for name in csv_header(path)},
            strings_can_be_null=True,
            include_columns=columns or [],
        ),
    )
    for batch in reader:
        yield pa.Table.from_batches([batch])


def with_loaded_at(table: pa.Table, loaded_at: datetime) -> pa.Table:
    # Time-zone aware: TIMESTAMPTZ on DuckDB, TIMESTAMP on BigQuery (both = an instant)
    column = pa.array([loaded_at] * table.num_rows, type=pa.timestamp("us", tz="UTC"))
    return table.append_column("_loaded_at", column)


def with_required(table: pa.Table, columns: list[str]) -> pa.Table:
    """Mark primary key columns non-nullable, matching the hint dlt derives from `primary_key`."""
    schema = pa.schema(
        field.with_nullable(False) if field.name in columns else field for field in table.schema
    )
    return table.cast(schema)


def read_orders(source_dir: Path) -> pa.Table:
    """The orders file, refusing malformed purchase times.

    The chunk and the cursor come from string order and the "YYYY-MM" prefix: one
    malformed value would pick the wrong month or poison the cursor.
    """
    return check_purchase_times(read_csv_as_strings(source_dir / ORDER_TABLES["orders"][0]))


def check_purchase_times(orders: pa.Table) -> pa.Table:
    purchased_at = pc.field("order_purchase_timestamp")
    bad = orders.filter(
        pc.is_valid(purchased_at) & ~pc.match_substring_regex(purchased_at, f"^{TIMESTAMP}$")
    )
    if bad.num_rows:
        examples = list(zip(bad["order_id"].to_pylist()[:3], bad["order_purchase_timestamp"].to_pylist()[:3], strict=True))
        raise ValueError(f"{bad.num_rows} orders with a malformed order_purchase_timestamp, e.g. {examples}")
    return orders


ORDER_KEY_COLUMNS = ["order_id", "customer_id", "order_purchase_timestamp"]
SOURCE_FILES = {**REFERENCE_TABLES, **{table: file for table, (file, _) in ORDER_TABLES.items()}}


class SourceDump:
    """The source files as tables of strings, with generated months after them (D112).

    `synthetic_until` unset: the files as they are. Set: orders, their items, payments
    and reviews, customers and sellers also get every generated month after the
    dump up to that month. Orders always get `_is_synthetic`, false for the files' rows.
    """

    def __init__(self, source_dir: Path) -> None:
        self.source_dir = source_dir
        self.synthetic_until: str | None = None
        # Order-update mode (#141): share of an earlier month's orders delivered again with a
        # new status, their items not; 0 = off
        self.order_update_share = 0.0

    def header(self, table: str) -> list[str]:
        header = csv_header(self.source_dir / SOURCE_FILES[table])
        return [*header, SYNTHETIC_FLAG] if table == "orders" else header

    @functools.cached_property
    def real_orders(self) -> pa.Table:
        return read_orders(self.source_dir)

    @functools.cache  # noqa: B019 - one Dump per process, the cache lives as long as it
    def _real(self, table: str) -> pa.Table:
        """A file read once per run: the generator needs it as well as the load."""
        if table == "orders":
            return self.real_orders
        return read_csv_as_strings(self.source_dir / SOURCE_FILES[table])

    @functools.cached_property
    def real_order_keys(self) -> pa.Table:
        """`order_id`, `customer_id` and purchase time of the file's orders, read in blocks."""
        path = self.source_dir / ORDER_TABLES["orders"][0]
        # Test dumps may lack customer_id: the key columns the file has
        columns = [name for name in ORDER_KEY_COLUMNS if name in csv_header(path)]
        blocks = list(csv_blocks(path, columns))
        keys = pa.concat_tables(blocks) if blocks else read_csv_as_strings(path).select(columns)
        return check_purchase_times(keys)

    @property
    def order_keys(self) -> pa.Table:
        """The same for every order the load can see: with generated months when set (D112)."""
        if self.synthetic_until:
            orders = self.table("orders")
            return orders.select([name for name in ORDER_KEY_COLUMNS if name in orders.column_names])
        return self.real_order_keys

    @functools.cached_property
    def last_real_month(self) -> str | None:
        last = pc.max(self.real_order_keys["order_purchase_timestamp"]).as_py()
        return last[:7] if last else None

    def order_rows(self, name: str, order_ids: pa.ChunkedArray) -> pa.Table:
        """The rows of an order table that belong to `order_ids`, filtered block by block."""
        if self.synthetic_until:
            table = self.table(name)
            return table.filter(pc.is_in(table["order_id"], value_set=order_ids))
        path = self.source_dir / SOURCE_FILES[name]
        parts = []
        for block in csv_blocks(path):
            if name == "orders":
                block = block.append_column(SYNTHETIC_FLAG, pa.array([False] * block.num_rows, pa.bool_()))
            parts.append(block.filter(pc.is_in(block["order_id"], value_set=order_ids)))
        return pa.concat_tables(parts) if parts else self.table(name)

    def order_updates(self, month: str) -> pa.Table:
        """Orders of `month` delivered again with a new status (`order_update_share`), only their rows."""
        return synthetic.status_updates(self.table("orders"), month, self.order_update_share)

    @functools.cache  # noqa: B019 - same as _real
    def _generate(self, until: str) -> dict[str, pa.Table]:
        real = synthetic.Dump({table: self._real(table) for table in synthetic.TABLES})
        generated = synthetic.generate(real, until)
        log.info(
            f"Generated months ({real.last_month}, {until}]: {generated['orders'].num_rows} orders, "
            f"{generated['sellers'].num_rows} new sellers"
        )
        return generated

    def table(self, name: str) -> pa.Table:
        until = self.synthetic_until
        if until and name in synthetic.TABLES:
            parts = [self._real(name), self._generate(until)[name]]
        elif name == "orders":
            parts = [self.real_orders]
        else:
            return read_csv_as_strings(self.source_dir / SOURCE_FILES[name])
        if name == "orders":
            parts = [
                part.append_column(SYNTHETIC_FLAG, pa.array([i > 0] * part.num_rows, pa.bool_()))
                for i, part in enumerate(parts)
            ]
        return pa.concat_tables(parts)

    def orders(self) -> pa.Table:
        return self.table("orders")


def refuse_conflicting_rows(table: pa.Table, primary_key: list[str], file_name: str) -> None:
    """Refuse two different rows with one key: dlt's merge would silently keep one.

    Identical rows pass, the merge collapses them and nothing is lost.
    """
    distinct_rows = table.group_by(table.column_names).aggregate([]).num_rows
    distinct_keys = table.group_by(primary_key).aggregate([]).num_rows
    if distinct_rows > distinct_keys:
        raise ValueError(f"{file_name}: {distinct_rows - distinct_keys} conflicting rows for one {primary_key}")


def previous_month(month: str) -> str:
    """'2018-01' -> '2017-12'."""
    year, mon = map(int, month.split("-"))
    return f"{year - (mon == 1):04d}-{(mon - 2) % 12 + 1:02d}"


def next_month(month: str) -> str:
    """'2017-12' -> '2018-01'."""
    year, mon = map(int, month.split("-"))
    return f"{year + mon // 12:04d}-{mon % 12 + 1:02d}"


def month_key(value: str) -> str:
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {value!r}")
    return value


def deletion_requests_table(destination: str) -> str:
    """The table of deletion requests, qualified for the destination's SQL (D105).

    `OLIST_DELETION_REQUESTS` = `schema.table` (default `pii_keys.deletion_requests`),
    the same variable dbt's deletion macros read. On BigQuery the dataset sits in
    GCP_PROJECT_ID. Checked, since it is pasted into SQL.
    """
    name = os.environ.get("OLIST_DELETION_REQUESTS", "pii_keys.deletion_requests")
    if not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+", name):
        raise ValueError(f"OLIST_DELETION_REQUESTS must be schema.table, got {name!r}")
    return f"`{GCP_PROJECT_ID}.{name}`" if destination == "bigquery" else name


def deletion_requests_required(destination: str) -> bool:
    """Whether a load to `destination` must find the request table (D105).

    `OLIST_DELETION_REQUESTS_REQUIRED` = destinations, comma-separated (`bigquery`);
    unset = none. A dataset with an applied request requires the table by itself
    (`read_deletion_requests`); the variable adds the case its log can't see: the
    raw dataset dropped together with the log. An unknown name is an error, not
    "not required": a typo must not switch the check off.
    """
    names = {n.strip() for n in os.environ.get("OLIST_DELETION_REQUESTS_REQUIRED", "").split(",")} - {""}
    if unknown := names - set(DESTINATIONS):
        raise ValueError(
            f"OLIST_DELETION_REQUESTS_REQUIRED must list destinations ({', '.join(DESTINATIONS)}), "
            f"got {', '.join(sorted(unknown))!r}"
        )
    return destination in names


def deletion_log_table(destination: str, dataset: str) -> str:
    """The log of applied deletion requests of a raw dataset (dbt's `deletion_log_relation`)."""
    if not re.fullmatch(r"[A-Za-z0-9_]+", dataset):
        raise ValueError(f"dataset must be letters, digits and '_', got {dataset!r}")
    name = f"{dataset}.deletion_log"
    return f"`{GCP_PROJECT_ID}.{name}`" if destination == "bigquery" else name


def read_deletion_requests(pipeline: dlt.Pipeline, destination: str) -> frozenset[str]:
    """The `customer_unique_id`s of the deletion requests applied to this raw dataset.

    Applied = not newer than the last `requests_until` of the dataset's
    `deletion_log`, which dbt's `apply_deletion_requests` writes after it deleted
    the people. A pending request's person still loads: left out before apply ran,
    their customer rows would be gone from raw and their orders could no longer be
    found. No log: nothing applied, everyone loads.

    Only DuckDB (local, Airflow's DuckDB DAG, tests) and BigQuery (prod, Airflow's
    BigQuery DAG, the BigQuery CI deletion job) have the request table; a
    destination without it loads everyone. Unless the table must be there: the log
    holds an applied request (people were deleted from this dataset, so a missing
    table is a dropped or misnamed one), or `deletion_requests_required` names the
    destination. Then the load stops before anything is written.
    """
    table = deletion_requests_table(destination)
    required = deletion_requests_required(destination)
    log = deletion_log_table(destination, pipeline.dataset_name)
    reason = f"OLIST_DELETION_REQUESTS_REQUIRED names {destination}"
    try:
        with pipeline.sql_client() as client:
            counted = client.execute_sql(f"select count(*) from {log} where applied_at is not null")
        applied = f"requested_at <= (select max(requests_until) from {log} where applied_at is not null)"
        if counted and counted[0][0]:
            required, reason = True, f"{log} holds applied requests"
    except DatabaseUndefinedRelation:
        applied = "1 = 0"
    try:
        with pipeline.sql_client() as client:
            rows = client.execute_sql(f"select distinct customer_unique_id from {table} where {applied}")
    except DatabaseUndefinedRelation:
        if required:
            raise RuntimeError(
                f"Deletion request table {table} not found, and {reason}: nothing loaded, "
                "since a load without the table would bring the deleted people back. "
                "Restore the table or fix OLIST_DELETION_REQUESTS."
            ) from None
        return frozenset()
    return frozenset(row[0] for row in rows or [])


def deleted_review_ids_table(destination: str) -> str:
    """The review ids of erased people (dbt's `deleted_reviews_relation`), next to the request table."""
    schema = deletion_requests_table(destination).strip("`").split(".")[-2]
    return f"`{GCP_PROJECT_ID}.{schema}.deleted_review_ids`" if destination == "bigquery" else f"{schema}.deleted_review_ids"


def read_deleted_review_ids(pipeline: dlt.Pipeline, destination: str) -> frozenset[str]:
    """Review ids `apply_deletion_requests` took out of raw with their person (#476).

    The labels CSVs in the repo still hold their rows; without this list a changed
    CSV would load them back. No table: nobody was erased (or the destination has
    no request table), nothing to leave out.
    """
    table = deleted_review_ids_table(destination)
    try:
        with pipeline.sql_client() as client:
            rows = client.execute_sql(f"select review_id from {table}")
    except DatabaseUndefinedRelation:
        return frozenset()
    return frozenset(row[0] for row in rows or [])


def review_ids_of_people(dump: SourceDump, people: frozenset[str]) -> frozenset[str]:
    """Review ids of the dump's orders of `people`, loaded or not yet (#476).

    The tombstone table holds the reviews apply found in raw; a person's reviews of
    months the load has not reached are not there yet, and their labels (in the repo's
    CSVs) must stay out of raw all the same.
    """
    if not people:
        return frozenset()
    _, customer_ids = suppress_people(dump.table("customers"), people)
    keys = dump.order_keys
    if "customer_id" not in keys.column_names:
        return frozenset()
    order_ids = keys.filter(pc.field("customer_id").isin(customer_ids))["order_id"]
    return frozenset(str(r) for r in dump.order_rows("order_reviews", order_ids)["review_id"].to_pylist() if r)


def suppress_people(customers: pa.Table, people: frozenset[str]) -> tuple[pa.Table, pa.Array]:
    """Customers without the requested people, and the dropped rows' `customer_id`s.

    `customer_id` is per order (D94: one person, many ids), so the orders of the
    people follow from the ids, and the order tables from the orders.
    """
    if not people:
        return customers, pa.array([], pa.string())
    # is_in gives false, not null, for a null id: such rows stay
    requested = pc.field("customer_unique_id").isin(pa.array(sorted(people), pa.string()))
    return customers.filter(~requested), customers.filter(requested)["customer_id"].combine_chunks()


def reference_row_counts(pipeline: dlt.Pipeline) -> dict[str, int]:
    """Rows of each reference table raw holds; a table it lacks is left out."""
    counts: dict[str, int] = {}
    for table in REFERENCE_TABLES:
        try:
            with pipeline.sql_client() as client:
                rows = client.execute_sql(f"select count(*) from {client.make_qualified_table_name(table)}")
        except DatabaseUndefinedRelation:
            continue
        assert rows, f"no result from the {table} row count"
        counts[table] = rows[0][0]
    return counts


@dlt.source(name="olist")
def olist_source(
    dump: SourceDump,
    until: str | None = None,
    next_only: bool = False,
    partitioned: bool = False,
    deleted_people: frozenset[str] = frozenset(),
    raw_rows: dict[str, int] | None = None,
):
    """The dump as dlt resources, without the people of `deleted_people` (D105).

    A deletion request removes a person from raw once (dbt's `apply_deletion_requests`);
    every load after that must leave them out too, or the next `replace` of customers and
    the next order month would bring them back.

    `raw_rows` = rows of the reference tables raw holds now (`reference_row_counts`):
    a file far below that is refused. None: no floor (a full refresh).
    """
    loaded_at = datetime.now(UTC)
    all_customers = dump.table("customers")
    customers, deleted_customer_ids = suppress_people(all_customers, deleted_people)
    if deleted_people:
        log.info(
            f"Deletion requests: {len(deleted_people)} people, "
            f"{len(deleted_customer_ids)} customer rows left out of this load"
        )

    for table_name, file_name in REFERENCE_TABLES.items():
        table = customers if table_name == "customers" else dump.table(table_name)
        # The floor counts the file's rows: erased people are not a shorter file
        file_rows = all_customers.num_rows if table_name == "customers" else table.num_rows
        # `replace`: an empty file would wipe the table, and the sellers snapshot would
        # close every seller's history (hard_deletes: new_record)
        if not table.num_rows:
            raise ValueError(f"{file_name} has no rows: refusing to replace {table_name}")
        loaded_rows = (raw_rows or {}).get(table_name, 0)
        if file_rows < REFERENCE_FLOOR * loaded_rows:
            raise ValueError(
                f"{file_name} has {file_rows} rows, raw {table_name} has {loaded_rows}: more than "
                f"{1 - REFERENCE_FLOOR:.0%} fewer, refusing to replace it (a cut-off file?). If the "
                "source really shrank, run once with --full-refresh (Airflow: param full_refresh)"
            )
        yield dlt.resource(
            [with_loaded_at(table, loaded_at)],
            name=table_name,
            write_disposition="replace",
        )

    chunk_start: dict[str, str | None] = {}  # "loaded_until": the cursor this chunk started from

    # Evaluated lazily, inside extract: state is read after `refresh` has reset it
    @functools.cache
    def chunk_order_ids() -> pa.ChunkedArray:
        """Order ids with purchase month in (loaded_until, until]; advances the state."""
        state = dlt.current.source_state()
        loaded_until = state.get(STATE_KEY)
        chunk_start["loaded_until"] = loaded_until
        # Timestamps are ISO strings, so string order = time order
        purchased_at = pc.field("order_purchase_timestamp")
        all_orders = dump.order_keys
        in_chunk = pc.is_valid(purchased_at)
        if loaded_until:
            in_chunk &= purchased_at >= next_month(loaded_until)
        orders = all_orders.filter(in_chunk)
        # `--next`: the first month after the cursor that has orders. Not simply the
        # next calendar month: the dump has empty months (2016-11), which would
        # never move the cursor.
        chunk_until = until
        if next_only and orders.num_rows:
            chunk_until = pc.min(orders["order_purchase_timestamp"]).as_py()[:7]
        if chunk_until:
            orders = orders.filter(purchased_at < next_month(chunk_until))
        if orders.num_rows:
            state[STATE_KEY] = pc.max(orders["order_purchase_timestamp"]).as_py()[:7]
        if dump.synthetic_until:
            state[SYNTHETIC_VERSION_KEY] = synthetic.VERSION
        log.info(
            f"Order chunk ({loaded_until or 'start'}, {chunk_until or 'end'}]: "
            f"{orders.num_rows} orders, state now {state.get(STATE_KEY)}"
        )
        # After the cursor moved: a month whose orders are all of deleted people is
        # still a loaded month
        if len(deleted_customer_ids):
            orders = orders.filter(~pc.field("customer_id").isin(deleted_customer_ids))
        return orders["order_id"]

    def order_rows(table_name: str, file_name: str, primary_key: list[str]):
        table = dump.order_rows(table_name, chunk_order_ids())
        if table_name == "orders" and dump.order_update_share and table.num_rows and chunk_start["loaded_until"]:
            # Order-update mode: orders of the month before the last loaded one come again, alone
            # (#141). Not the last loaded month: its items share the cursor's `_loaded_at`, which
            # the incremental `>=` filter keeps anyway; items loaded one run earlier are the case
            updated_month = previous_month(chunk_start["loaded_until"])
            updates = dump.order_updates(updated_month)
            if len(deleted_customer_ids):
                updates = updates.filter(~pc.field("customer_id").isin(deleted_customer_ids))
            log.info(f"Order updates: {updates.num_rows} orders of {updated_month} delivered again")
            table = pa.concat_tables([table, updates])
        refuse_conflicting_rows(table, primary_key, file_name)
        yield with_loaded_at(with_required(table, primary_key), loaded_at)

    for table_name, (file_name, primary_key) in ORDER_TABLES.items():
        resource = dlt.resource(
            order_rows(table_name, file_name, primary_key),
            name=table_name,
            write_disposition="merge",
            primary_key=primary_key,
        )
        if partitioned:
            # PARTITION BY DATE(_loaded_at): day, not hour, stays within BigQuery's
            # 4,000 partitions per table for about 11 years of daily loads
            bigquery_adapter(resource, partition="_loaded_at")
        yield resource


def read_review_labels(labels_dir: Path) -> tuple[pa.Table, str]:
    """Every label batch as one table of strings, and a short sha of the files' content."""
    paths = sorted(labels_dir.glob("*.csv"))
    sha = hashlib.sha256()
    for path in paths:
        sha.update(path.name.encode())
        sha.update(path.read_bytes())
    tables = [
        pacsv.read_csv(
            path,
            parse_options=pacsv.ParseOptions(newlines_in_values=True),
            convert_options=pacsv.ConvertOptions(
                column_types={name: pa.string() for name in csv_header(path)},
                strings_can_be_null=True,
                # only an empty field is null: "N/A" is a real translation (of "N/D")
                null_values=[""],
            ),
        )
        for path in paths
    ]
    return pa.concat_tables(tables) if tables else pa.table({}), sha.hexdigest()[:16]


def loaded_labels_sha(pipeline: dlt.Pipeline) -> str | None:
    try:
        with pipeline.sql_client() as client:
            labels = client.make_qualified_table_name("review_labels")
            rows = client.execute_sql(f"select max(labels_sha) from {labels}")
    except DatabaseUndefinedRelation:
        return None
    return rows[0][0] if rows else None


def label_new_reviews(pipeline: dlt.Pipeline, labels_dir: Path) -> None:
    """Label review texts that have no label yet, as a new batch file next to the others.

    A repeated text gets its label copied; a text never seen goes to the Claude API, only
    with ANTHROPIC_API_KEY set (D92). On the static dump nothing is open: one query, no call.
    """
    import sys

    sys.path.insert(0, str(ROOT / "ingestion" / "review_labels"))
    import classify_api

    loaded = pipeline.default_schema.tables.get("order_reviews", {}).get("columns", {})
    if not {"review_comment_title", "review_comment_message"} <= loaded.keys():
        return  # nothing loaded yet, or a feed without review texts
    try:
        with pipeline.sql_client() as client:
            reviews = client.make_qualified_table_name("order_reviews")
            rows = client.execute_sql(
                f"""
                select distinct review_id, review_score,
                    coalesce(review_comment_title, ''), coalesce(review_comment_message, '')
                from {reviews}
                where coalesce(review_comment_title, '') <> '' or coalesce(review_comment_message, '') <> ''
                """
            )
    except DatabaseUndefinedRelation:
        return
    keys = ["review_id", "review_score", "review_comment_title", "review_comment_message"]
    texts = [dict(zip(keys, map(str, row), strict=True)) for row in rows or []]
    classify_api.label_new_reviews(texts, labels_dir, max_texts=LABEL_MAX_TEXTS)


def load_review_labels(pipeline: dlt.Pipeline, labels_dir: Path, erased: frozenset[str] = frozenset()) -> int:
    """Replace raw.review_labels when the label files changed; returns the rows loaded.

    Not tied to the order months: labels change with the repo, not with the dump, and
    a run that skips the orders still has to bring new labels (prod deploys, Airflow).
    The files' sha is stored in every row, so an unchanged repo costs one query.
    """
    table, sha = read_review_labels(labels_dir)
    if table.num_rows and erased:
        left_out = pc.field("review_id").isin(pa.array(sorted(erased), pa.string()))
        removed = sorted(str(r) for r in table.filter(left_out)["review_id"].to_pylist())
        if removed:
            # The stored sha covers the left-out ids too: a person erased after the labels
            # were loaded changes it once, and the reload drops their rows
            sha = hashlib.sha256((sha + ",".join(removed)).encode()).hexdigest()[:16]
            table = table.filter(~left_out)
    if not table.num_rows:
        log.info("No review label files: review_labels not loaded")
        return 0
    if loaded_labels_sha(pipeline) == sha:
        log.info(f"Review labels unchanged ({sha}): load skipped")
        return 0
    table = table.append_column("labels_sha", pa.array([sha] * table.num_rows, type=pa.string()))
    table = with_loaded_at(with_required(table, ["review_id"]), datetime.now(UTC))
    pipeline.run(
        dlt.resource([table], name="review_labels", write_disposition="replace", primary_key="review_id")
    )
    log.info(f"Review labels {sha}: {table.num_rows} rows loaded")
    return table.num_rows


def loaded_holiday_years(pipeline: dlt.Pipeline) -> set[int]:
    try:
        with pipeline.sql_client() as client:
            holidays = client.make_qualified_table_name("holidays")
            rows = client.execute_sql(f"select distinct holiday_year from {holidays}")
    except DatabaseUndefinedRelation:
        return set()
    return {int(row[0]) for row in rows or []}


def load_holidays(pipeline: dlt.Pipeline, today: date) -> int:
    """Load the holidays of the years raw.holidays lacks; returns the rows loaded.

    Years are final once loaded (a holiday list does not change), so a normal run
    costs one query and no request; the first run of a year brings the next one.
    Everything is fetched and checked before the first write: a feed that is down or
    answers wrongly fails the run and leaves raw.holidays as it was (the missing years
    are tried again on the next run). Not tied to the order months, like the labels.
    """
    wanted = set(range(HOLIDAYS_FIRST_YEAR, today.year + 2))
    missing = sorted(wanted - loaded_holiday_years(pipeline))
    if not missing:
        log.info("Holidays complete: load skipped")
        return 0
    rows = holidays_feed.fetch_years(missing)
    table = pa.Table.from_pylist(rows, schema=pa.schema([(c, pa.string()) for c in HOLIDAY_COLUMNS]))
    table = with_loaded_at(with_required(table, ["holiday_date"]), datetime.now(UTC))
    pipeline.run(
        dlt.resource([table], name="holidays", write_disposition="merge", primary_key="holiday_date")
    )
    log.info(f"Holidays {missing[0]}-{missing[-1]}: {table.num_rows} rows loaded")
    return table.num_rows


def lenient_date(text: str) -> date:
    """A 'YYYY-MM-DD' prefix as a date; an impossible day (2018-06-31) is clamped to the month's last day.

    The weather range comes from raw order times, which the loader checks only for form (read_orders):
    a bad one is dbt's to flag (fault injection: impossible purchase time), not a reason to fail the ingest.
    """
    # A year outside the window (1900, 0000, 9999) would ask the feeds for ~100 yearly chunks the
    # archive does not have, or overflow `date`: it is clamped to the window's edge (#477)
    year = min(max(int(text[:4]), FEED_FIRST_YEAR), FEED_LAST_YEAR)
    month, day = int(text[5:7]), int(text[8:10])
    last_day = (date(year + month // 12, month % 12 + 1, 1) - timedelta(days=1)).day
    return date(year, month, min(day, last_day))


def weather_range(pipeline: dlt.Pipeline, today: date) -> tuple[date, date] | None:
    """Days of weather raw lacks: after the last loaded day (or from the first purchase) up to
    the last purchase + WEATHER_TAIL_DAYS, capped at the last day the archive has. None = complete."""
    with pipeline.sql_client() as client:
        orders = client.make_qualified_table_name("orders")
        try:
            bounds = client.execute_sql(
                f"select min(substr(order_purchase_timestamp, 1, 10)), max(substr(order_purchase_timestamp, 1, 10)) from {orders}"
            )
        except DatabaseUndefinedRelation:
            return None
        assert bounds, "no result from the order dates query"
        first, last = bounds[0]
        try:
            weather = client.make_qualified_table_name("weather_daily")
            latest = client.execute_sql(f"select max(weather_date) from {weather}")
        except DatabaseUndefinedRelation:
            latest = None
        loaded = latest[0][0] if latest else None
    if first is None:
        return None
    start = date.fromisoformat(loaded) + timedelta(days=1) if loaded else lenient_date(first)
    end = min(lenient_date(last) + timedelta(days=WEATHER_TAIL_DAYS), weather_feed.last_available_day(today))
    return (start, end) if start <= end else None


def load_weather(pipeline: dlt.Pipeline, today: date) -> int:
    """Load the weather of the days raw lacks; returns the rows loaded.

    Order dates (the dump and the generated months, D112) are history: the archive has them
    for good, so a normal run costs two queries and no request. A longer feed (or a later
    first load) fetches only the days after the last loaded one. Everything is fetched and
    checked before the first write: a feed that is down or answers wrongly fails the run and
    leaves raw.weather_daily as it was.
    """
    missing = weather_range(pipeline, today)
    if missing is None:
        log.info("Weather complete: load skipped")
        return 0
    rows = weather_feed.fetch_range(*missing)
    table = pa.Table.from_pylist(rows, schema=pa.schema([(c, pa.string()) for c in WEATHER_COLUMNS]))
    table = with_loaded_at(with_required(table, ["state", "weather_date"]), datetime.now(UTC))
    pipeline.run(
        dlt.resource([table], name="weather_daily", write_disposition="merge", primary_key=["state", "weather_date"])
    )
    log.info(f"Weather {missing[0]}..{missing[1]}: {table.num_rows} rows loaded")
    return table.num_rows


def fx_range(pipeline: dlt.Pipeline, today: date) -> tuple[date, date] | None:
    """Days of rates to ask for: the last FX_TRAILING_DAYS loaded days again and everything after
    (or, on the first load, from FX_LEAD_DAYS before the first purchase) up to today. None = no orders yet."""
    with pipeline.sql_client() as client:
        orders = client.make_qualified_table_name("orders")
        try:
            bounds = client.execute_sql(f"select min(substr(order_purchase_timestamp, 1, 10)) from {orders}")
        except DatabaseUndefinedRelation:
            return None
        assert bounds, "no result from the order dates query"
        first = bounds[0][0]
        try:
            fx = client.make_qualified_table_name("fx_rates_daily")
            latest = client.execute_sql(f"select max(rate_date) from {fx}")
        except DatabaseUndefinedRelation:
            latest = None
        loaded = latest[0][0] if latest else None
    if first is None:
        return None
    if loaded:
        return date.fromisoformat(loaded) - timedelta(days=FX_TRAILING_DAYS), today
    return lenient_date(first) - timedelta(days=FX_LEAD_DAYS), today


def load_fx_rates(pipeline: dlt.Pipeline, today: date) -> int:
    """Load the rates that are new or changed since the last run; returns the rows written.

    The range (see fx_range) is fetched and checked in full before the first write: a feed that is
    down or answers wrongly fails the run and leaves raw.fx_rates_daily as it was. Rows equal to
    what raw already has are not written, so a quiet day (weekend, bank holiday) is 0 new data and
    does not start a rebuild.
    """
    asked = fx_range(pipeline, today)
    if asked is None:
        log.info("FX rates: no orders yet, load skipped")
        return 0
    fetched = fx_feed.fetch_range(*asked)
    with pipeline.sql_client() as client:
        try:
            fx = client.make_qualified_table_name("fx_rates_daily")
            raw_rates = client.execute_sql(
                f"select rate_date, brl_per_usd, source from {fx} where rate_date >= '{asked[0].isoformat()}'"
            )
            known = {str(day): (str(rate), str(source)) for day, rate, source in raw_rates or []}
        except DatabaseUndefinedRelation:
            known = {}
    rows = [r for r in fetched if known.get(r["rate_date"]) != (r["brl_per_usd"], r["source"])]
    if not rows:
        log.info(f"FX rates {asked[0]}..{asked[1]}: nothing new")
        return 0
    table = pa.Table.from_pylist(rows, schema=pa.schema([(c, pa.string()) for c in FX_COLUMNS]))
    table = with_loaded_at(with_required(table, ["rate_date", "brl_per_usd"]), datetime.now(UTC))
    pipeline.run(dlt.resource([table], name="fx_rates_daily", write_disposition="merge", primary_key="rate_date"))
    log.info(f"FX rates {asked[0]}..{asked[1]}: {table.num_rows} new or changed rates loaded")
    return table.num_rows


def loaded_until(pipeline: dlt.Pipeline) -> str | None:
    return pipeline.state.get("sources", {}).get("olist", {}).get(STATE_KEY)


OrdersStatus = tuple[int, str | None, datetime | None]


def orders_status(pipeline: dlt.Pipeline) -> OrdersStatus | None:
    """Count, last purchase time and last `_loaded_at` of raw orders; None without the table."""
    try:
        with pipeline.sql_client() as client:
            orders = client.make_qualified_table_name("orders")
            rows = client.execute_sql(
                f"select count(*), max(order_purchase_timestamp), max(_loaded_at) from {orders}"
            )
    except DatabaseUndefinedRelation:
        return None
    assert rows, "no result from the orders status query"
    total, last_order_at, last_loaded_at = rows[0]
    return total, last_order_at, last_loaded_at


def restore_cursor(pipeline: dlt.Pipeline, status: OrdersStatus | None) -> str | None:
    """The last loaded purchase month, local state checked against the destination.

    The cursor comes from the local dlt state when it matches the last purchase month
    of raw orders (`status`, the query the feed status needs anyway). Otherwise it is
    read from the destination, the same restore a run would do, but only that: no
    local cursor (fresh runner or volume), or one the destination doesn't have (a
    new, deleted or replaced DuckDB file, a dropped dataset; the pipeline name is
    not per file). Such a local state is dropped first: dlt keeps a local state that
    is newer than the destination's, and the load would then start after its cursor.
    With packages a failed run left behind the local state stays as it is: only a
    load retries them.
    """
    if pipeline.has_pending_data:
        return loaded_until(pipeline)
    local_cursor = loaded_until(pipeline)
    last_order_at = status[1] if status else None
    if local_cursor != (last_order_at[:7] if last_order_at else None):
        if local_cursor:
            log.info(
                f"Local dlt state has orders until {local_cursor}, the destination "
                f"until {last_order_at[:7] if last_order_at else 'none'}: state reset from the destination"
            )
            pipeline.drop()
        pipeline.sync_destination()
    return loaded_until(pipeline)


def check_synthetic_version(pipeline: dlt.Pipeline, cursor: str | None, last_real_month: str | None) -> None:
    """Refuse a load onto generated months of another generator version (D112).

    The loader regenerates every loaded month for the reference snapshots: months of
    another version would come out different, and their orders would lose their
    customers and sellers. A full refresh reloads the dump and generates anew.
    """
    if not (cursor and last_real_month and cursor > last_real_month):
        return
    loaded = pipeline.state.get("sources", {}).get("olist", {}).get(SYNTHETIC_VERSION_KEY)
    if loaded != synthetic.VERSION:
        raise SystemExit(
            f"Raw holds generated months up to {cursor} of generator version {loaded}, the generator "
            f"is version {synthetic.VERSION}: run once with --full-refresh (Airflow: param full_refresh)"
        )


def synthetic_until(
    last_real_month: str | None,
    cursor: str | None,
    until: str | None,
    next_only: bool,
    every_hours: float | None,
    last_loaded_at: datetime | None,
    now: datetime,
    max_months: int | None = None,
) -> str | None:
    """The last generated month this run's dump needs; None: the files alone (D112).

    A cursor past the dump keeps its generated months, so that the reference
    snapshots (replaced on every load) keep their generated customers and sellers.
    With `every_hours`: `--until` past the dump generates up to it; `--next` on a
    used-up dump adds the month after the cursor once the last load of orders is
    `every_hours` old (minus SYNTHETIC_SLACK).

    `max_months` (D116) ends the feed that many months after the dump: `--next` at
    the end generates nothing more (the loaded months stay), `--until` past it is
    refused.
    """
    if not last_real_month:
        return None
    feed_end = last_real_month
    for _ in range(max_months or 0):
        feed_end = next_month(feed_end)
    if max_months is not None and until and until > feed_end:
        raise SystemExit(
            f"--until {until} is past the end of the generated feed, {feed_end} "
            f"({max_months} months after the dump, --synthetic-max-months)"
        )
    months = [cursor] if cursor and cursor > last_real_month else []
    if every_hours is not None:
        if until and until > last_real_month:
            months.append(until)
        elif next_only and cursor and cursor >= last_real_month:
            if max_months is not None and cursor >= feed_end:
                log.info(f"Generated feed ended: {max_months} months after the dump, last month {feed_end}")
                return max(months) if months else None
            if last_loaded_at and last_loaded_at.tzinfo is None:
                last_loaded_at = last_loaded_at.replace(tzinfo=UTC)
            due = last_loaded_at is None or now - last_loaded_at >= timedelta(hours=every_hours) - SYNTHETIC_SLACK
            if due:
                months.append(next_month(cursor))
            else:
                log.info(f"Next generated month due {every_hours:g} h after the last load ({last_loaded_at})")
    return max(months) if months else None


def nothing_to_load(pipeline: dlt.Pipeline, dump: SourceDump, until: str | None, cursor: str | None) -> bool:
    """True when the dump has no order month after the cursor (up to `until`).

    Decided before the load: a dlt run reads its state from the destination, then
    replaces the reference tables and runs four merges even for a chunk of 0 orders,
    and every one is a billed query (BigQuery bills at least 10 MB each). The cursor
    is restore_cursor()'s. Anything unclear means "load as usual": no cursor anywhere
    (first load) or packages a failed run left behind (only a load retries them).
    Reference tables are not reloaded on a skipped run; in the dump they never change.
    """
    if pipeline.has_pending_data or not cursor:
        return False
    purchased_at = pc.field("order_purchase_timestamp")
    left = purchased_at >= next_month(cursor)
    if until:
        left &= purchased_at < next_month(until)
    return dump.order_keys.filter(left).num_rows == 0


def new_columns(load_info: LoadInfo, schema: Schema) -> dict[str, list[str]]:
    """Columns this load added to raw tables that existed before it: table -> names.

    From each load package's schema update (what the load changed in dlt's schema,
    restored from the destination on a fresh runner). A table the load created
    (first load, `--full-refresh`) comes with all its columns and is not a change.
    dlt's own tables and columns are skipped.
    """
    added: dict[str, list[str]] = {}
    for package in load_info.load_packages:
        for table, update in package.schema_update.items():
            if table.startswith("_dlt"):
                continue
            # The loader's own columns are not source changes (D112: `_is_synthetic`
            # reaches an existing raw table with its first load after the change)
            source_columns = [c for c in schema.tables[table].get("columns", {}) if not c.startswith("_dlt")]
            columns = [c for c in update.get("columns", {}) if c in source_columns and c not in LOADER_COLUMNS]
            existing = [c for c in source_columns if c not in LOADER_COLUMNS]
            if columns and len(columns) < len(existing):
                added.setdefault(table, []).extend(columns)
    return added


def removed_columns(dump: SourceDump, schema: Schema) -> dict[str, list[str]]:
    """Raw columns the source file no longer has: table -> names.

    dlt keeps such a column and loads nulls into it, so it is reported on every load
    while the file lacks it, not only on the first: no extra state, and the problem
    stays visible until it is fixed. Header names go through dlt's naming convention
    first, as dlt does when it loads them. The loader's columns (`_loaded_at`,
    `_is_synthetic`) and dlt's own are not in the file.
    """
    removed: dict[str, list[str]] = {}
    for table in SOURCE_FILES:
        if table not in schema.tables:
            continue
        header = {schema.naming.normalize_identifier(name) for name in dump.header(table)}
        missing = [
            column
            for column in schema.tables[table].get("columns", {})
            if column not in LOADER_COLUMNS and not column.startswith("_dlt") and column not in header
        ]
        if missing:
            removed[table] = missing
    return removed


def feed_status(
    status: OrdersStatus | None,
    orders_loaded: int,
    added_columns: dict[str, list[str]],
    dropped_columns: dict[str, list[str]],
    labels_loaded: int = 0,
    holidays_loaded: int = 0,
    weather_loaded: int = 0,
    fx_loaded: int = 0,
) -> dict[str, object]:
    """This run's order count and column changes + the raw orders table as it is now.

    `last_loaded_at` only moves when a run brings orders (merge of 0 rows writes
    nothing): the same signal as `dbt source freshness`.
    """
    assert status is not None, "no raw orders table after the run"
    total, last_order_at, last_loaded_at = status
    # Airflow renders it into a dbt command line (Elementary's clock): a value from
    # the dump that isn't a plain timestamp must stop the run, not reach a shell
    if last_order_at is not None and not re.fullmatch(TIMESTAMP, last_order_at):
        raise ValueError(f"max order_purchase_timestamp is not a timestamp: {last_order_at!r}")
    return {
        "orders_loaded": orders_loaded,
        # New review labels are new data too: Airflow and the prod deploy rebuild for them
        "labels_loaded": labels_loaded,
        # New holiday years change dim_date: same rule
        "holidays_loaded": holidays_loaded,
        # New weather days change fct_order_weather: same rule
        "weather_loaded": weather_loaded,
        # New or corrected exchange rates change fct_fx_rates_daily and fct_order_fx: same rule
        "fx_loaded": fx_loaded,
        "orders_total": total,
        "last_order_at": last_order_at,
        "last_loaded_at": last_loaded_at.isoformat() if last_loaded_at else None,
        "new_columns": added_columns,
        "removed_columns": dropped_columns,
    }


def make_destination(name: str, duckdb_path: Path):
    if name == "bigquery":
        # No key given: dlt falls back to Application Default Credentials
        credentials = GcpServiceAccountCredentials()
        credentials.project_id = GCP_PROJECT_ID
        return dlt.destinations.bigquery(credentials=credentials, location=BQ_LOCATION)
    if name == "databricks":
        # Files are staged in a Unity Catalog volume dlt manages in the dataset's schema
        credentials = {
            "server_hostname": os.environ["DATABRICKS_HOST"],
            "http_path": os.environ["DATABRICKS_HTTP_PATH"],
            "catalog": DATABRICKS_CATALOG,
        }
        if os.environ.get("DATABRICKS_CLIENT_ID"):
            credentials["client_id"] = os.environ["DATABRICKS_CLIENT_ID"]
            credentials["client_secret"] = os.environ["DATABRICKS_CLIENT_SECRET"]
        else:
            credentials["access_token"] = os.environ["DATABRICKS_TOKEN"]
        return dlt.destinations.databricks(credentials=credentials)
    if name == "snowflake":
        # Files go through each table's internal stage (PUT + COPY INTO)
        credentials = {
            "host": os.environ["SNOWFLAKE_ACCOUNT"],
            "username": os.environ.get("SNOWFLAKE_USER", "OLIST_SVC"),
            "database": os.environ.get("SNOWFLAKE_DATABASE", "OLIST"),
            "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "OLIST_WH"),
            "role": os.environ.get("SNOWFLAKE_ROLE", "OLIST_RUNNER"),
            "private_key_path": os.path.expanduser(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]),
        }
        return dlt.destinations.snowflake(credentials=credentials)
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    return dlt.destinations.duckdb(str(duckdb_path))


def main() -> None:
    logs.configure()
    # Stage `load` of the run's trace (D143); the exporters come from the environment
    with tracing.stage("load"):
        run()


def run() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--destination", choices=DESTINATIONS, default="duckdb")
    chunk = parser.add_mutually_exclusive_group()
    chunk.add_argument(
        "--until", type=month_key, help="load order months up to this one, YYYY-MM (default: all)"
    )
    chunk.add_argument(
        "--next", action="store_true", help="load only the next month that has orders"
    )
    parser.add_argument(
        "--dataset", default="raw", help="target schema (DuckDB, Databricks, Snowflake) / dataset (BigQuery)"
    )
    parser.add_argument(
        "--duckdb-path", type=Path, default=DUCKDB_PATH, help="DuckDB file (default: %(default)s)"
    )
    parser.add_argument(
        "--full-refresh", action="store_true", help="drop raw tables and dlt state first"
    )
    parser.add_argument(
        "--synthetic-every-hours",
        type=float,
        metavar="H",
        help="after the dump: --next loads a generated month once the last load is H hours old (D112)",
    )
    parser.add_argument(
        "--synthetic-max-months",
        type=int,
        metavar="N",
        help="the generated feed ends N months after the dump: --next adds nothing past it, --until past it is refused (D116)",
    )
    parser.add_argument(
        "--order-updates",
        type=float,
        default=0.0,
        metavar="SHARE",
        help="test aid (#141): deliver this share of the orders of the month before the last loaded one "
        "again with status canceled, without their items",
    )
    args = parser.parse_args()

    # OLIST_DUMP_DIR: a scaled dump for the scale test (ingestion/scale_dump.py, #250)
    dump_dir = os.environ.get("OLIST_DUMP_DIR")
    dump = SourceDump(Path(dump_dir) if dump_dir else Path(kagglehub.dataset_download(KAGGLE_DATASET)))
    pipeline = dlt.pipeline(
        # Separate state per destination and dataset. Not per DuckDB file: Airflow's
        # file has its own dlt state dir (container volume); a local cursor from
        # another file is caught by nothing_to_load().
        pipeline_name=f"olist_{args.destination}"
        + ("" if args.dataset == "raw" else f"_{args.dataset}"),
        destination=make_destination(args.destination, args.duckdb_path),
        dataset_name=args.dataset,
    )
    status = None if args.full_refresh else orders_status(pipeline)
    cursor = None if args.full_refresh else restore_cursor(pipeline, status)
    check_synthetic_version(pipeline, cursor, dump.last_real_month)
    dump.order_update_share = args.order_updates
    dump.synthetic_until = synthetic_until(
        dump.last_real_month,
        cursor,
        args.until,
        args.next,
        args.synthetic_every_hours,
        status[2] if status else None,
        datetime.now(UTC),
        args.synthetic_max_months,
    )
    if not args.full_refresh and nothing_to_load(pipeline, dump, args.until, cursor):
        log.info(f"No new order months after {loaded_until(pipeline)}: load skipped")
        orders_loaded, added_columns, dropped_columns = 0, {}, {}
    else:
        source = olist_source(
            dump,
            until=args.until,
            next_only=args.next,
            partitioned=args.destination == "bigquery",
            deleted_people=read_deletion_requests(pipeline, args.destination),
            raw_rows=None if args.full_refresh else reference_row_counts(pipeline),
        )
        load_info = pipeline.run(source, refresh="drop_sources") if args.full_refresh else pipeline.run(source)
        log.info("load_info", info=str(load_info))
        normalize_info = pipeline.last_trace.last_normalize_info if pipeline.last_trace else None
        assert normalize_info is not None, "pipeline.run() finished without a normalize step"
        orders_loaded = normalize_info.row_counts.get("orders", 0)
        added_columns = new_columns(load_info, pipeline.default_schema)
        for table, columns in added_columns.items():
            log.info(f"New source columns in {table}: {', '.join(columns)} (stored in raw only)")
        dropped_columns = removed_columns(dump, pipeline.default_schema)
        for table, columns in dropped_columns.items():
            log.info(f"Source columns missing in {table}: {', '.join(columns)} (loaded as nulls)")
        status = orders_status(pipeline)
    label_new_reviews(pipeline, LABELS_DIR)
    erased = read_deleted_review_ids(pipeline, args.destination) | review_ids_of_people(
        dump, read_deletion_requests(pipeline, args.destination)
    )
    labels_loaded = load_review_labels(pipeline, LABELS_DIR, erased)
    holidays_loaded = load_holidays(pipeline, datetime.now(UTC).date())
    weather_loaded = load_weather(pipeline, datetime.now(UTC).date())
    fx_loaded = load_fx_rates(pipeline, datetime.now(UTC).date())
    # Last line on purpose: Airflow's BashOperator pushes it as the task's XCom
    print(json.dumps(feed_status(status, orders_loaded, added_columns, dropped_columns, labels_loaded, holidays_loaded, weather_loaded, fx_loaded)))


if __name__ == "__main__":
    main()
