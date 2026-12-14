"""Run the spike of #526: Spark writes one Iceberg table, Trino and ClickHouse read it after every change.

    uv run python -m iceberg_lakehouse.spike --csv-dir <folder with the Olist CSVs>

Starts its own Compose project from empty storage, writes `results.json`, prints the matrix and stops the project
(`--keep` leaves it running). An operation an engine cannot do is a result, not an error of the script.
"""

import argparse
import csv
import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

from iceberg_lakehouse import catalog

HERE = Path(__file__).parent
COMPOSE = ["docker", "compose", "-f", str(HERE / "docker-compose.yml")]
TRINO = "http://127.0.0.1:8095"
CLICKHOUSE = "http://127.0.0.1:8124"
PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0"
ICEBERG = "iceberg.sales.order_items"
CH_TABLE = "lake.`sales.order_items`"


def compose(*args: str, capture: bool = False) -> str:
    done = subprocess.run([*COMPOSE, *args], capture_output=capture, text=True, encoding="utf-8", errors="replace")
    if done.returncode:
        raise RuntimeError(
            f"docker compose {' '.join(args)} failed:\n{(done.stdout or '')[-2000:]}\n{(done.stderr or '')[-4000:]}"
        )
    return done.stdout or ""


def spark(step: str) -> dict[str, Any]:
    out = compose(
        "--profile",
        "spark",
        "run",
        "--rm",
        "-T",
        "spark",
        "/opt/spark/bin/spark-submit",
        "--conf",
        "spark.jars.ivy=/ivy",
        "--driver-memory",
        "1g",
        "--packages",
        PACKAGES,
        "/spike/spark_step.py",
        step,
        capture=True,
    )
    line = next(line for line in out.splitlines() if line.startswith("RESULT "))
    return json.loads(line.removeprefix("RESULT "))


def trino(sql: str) -> list[list[Any]]:
    request = urllib.request.Request(
        f"{TRINO}/v1/statement", data=sql.encode(), headers={"X-Trino-User": "spike"}, method="POST"
    )
    rows: list[list[Any]] = []
    while True:
        with urllib.request.urlopen(request, timeout=300) as response:
            page = json.load(response)
        if "error" in page:
            raise RuntimeError(page["error"]["message"])
        rows.extend(page.get("data", []))
        if "nextUri" not in page:
            return rows
        request = urllib.request.Request(page["nextUri"], headers={"X-Trino-User": "spike"})


def clickhouse(sql: str, **settings: Any) -> list[list[str]]:
    query = urllib.parse.urlencode({"user": "spike", "password": "spike", "allow_database_iceberg": 1, **settings})
    request = urllib.request.Request(f"{CLICKHOUSE}/?{query}", data=sql.encode(), method="POST")
    try:
        with urllib.request.urlopen(request, timeout=300) as response:
            text = response.read().decode()
    except urllib.error.HTTPError as error:
        raise RuntimeError(error.read().decode()[:600]) from error
    return [line.split("\t") for line in text.splitlines()]


def attempt(action: Callable[[], Any]) -> dict[str, Any]:
    """Run `action`; keep the answer or the engine's own message."""
    try:
        return {"ok": True, "value": action()}
    except (RuntimeError, urllib.error.URLError, OSError) as error:
        return {"ok": False, "error": str(error).strip()[:600]}


def totals_trino() -> list[str]:
    rows, price = trino(f"select count(*), sum(price) from {ICEBERG}")[0]
    return [str(rows), str(price)]


def totals_clickhouse() -> list[str]:
    return clickhouse(f"select count(), toDecimal64(sum(price), 2) from {CH_TABLE}")[0]


def compare(spark_facts: dict[str, Any]) -> dict[str, Any]:
    """Row count and sum(price) of the three engines against what Spark sees."""
    expected = [str(spark_facts["rows"]), spark_facts["price"]]
    result: dict[str, Any] = {"spark": {"ok": True, "value": expected}}
    for engine, read in (("trino", totals_trino), ("clickhouse", totals_clickhouse)):
        got = attempt(read)
        if got["ok"]:
            value = got["value"]
            got["same"] = int(value[0]) == int(expected[0]) and Decimal(value[1]) == Decimal(expected[1])
        result[engine] = got
    return result


def reference(csv_dir: Path) -> tuple[int, Decimal]:
    with (csv_dir / "olist_order_items_dataset.csv").open(encoding="utf-8", newline="") as handle:
        prices = [Decimal(row["price"]) for row in csv.DictReader(handle)]
    return len(prices), sum(prices, Decimal(0))


def storage_with(keys: dict[str, str], *args: str) -> str:
    """Run one `aws s3` command against the store with exactly these keys.

    The error keeps only what `aws` said: the command line carries the keys, and results.json is committed.
    """
    environment = [part for name, value in keys.items() for part in ("-e", f"{name}={value}")]
    done = subprocess.run(
        [*COMPOSE, "run", "--rm", "-T", "--no-deps", *environment, "--entrypoint", "aws", "bucket-setup", "s3", *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if done.returncode:
        said = [line for line in done.stderr.splitlines() if "error" in line.lower()]
        raise RuntimeError(said[-1] if said else f"aws exited with {done.returncode}")
    return done.stdout


def vended_scope(credential: str) -> dict[str, Any]:
    """Keys vended to the read-only principal for `sales.order_items`, used to read a file of that and of another table.

    The file names come from a listing with the store's own root keys; the two reads use only the vended ones.
    """
    keys = catalog.vended_credentials(credential, "sales", "order_items")
    root = {"AWS_ACCESS_KEY_ID": "polaris_root", "AWS_SECRET_ACCESS_KEY": "polaris_pass", "AWS_SESSION_TOKEN": ""}
    result = {}
    for table in ("sales/order_items", "restricted/order_customers"):
        listing = storage_with(root, "ls", f"s3://lake/{table}/data/", "--recursive")
        name = next(line.split()[-1] for line in listing.splitlines() if line.endswith(".parquet"))
        result[table] = attempt(lambda name=name: len(storage_with(keys, "cp", f"s3://lake/{name}", "/dev/null")) >= 0)
    return result


def start() -> dict[str, str]:
    compose("--profile", "engines", "--profile", "spark", "down", "-v", "--remove-orphans")
    (HERE / "secrets").mkdir(exist_ok=True)
    env = HERE / "secrets" / "engines.env"
    env.write_text("", encoding="utf-8")  # the engine services name it, Compose wants it to exist
    compose("up", "-d", "--wait", "polaris")
    credentials = catalog.create()
    env.write_text(
        "".join(f"{name.upper()}_CREDENTIAL={value}\n" for name, value in credentials.items()),
        encoding="utf-8",
        newline="\n",
    )
    compose("--profile", "engines", "up", "-d", "--wait", "trino", "clickhouse")
    clickhouse(
        "create database lake engine = DataLakeCatalog('http://polaris:8181/api/catalog/v1') settings"
        " catalog_type = 'rest', warehouse = 'lake', auth_scope = 'PRINCIPAL_ROLE:ALL',"
        f" catalog_credential = '{credentials['clickhouse']}',"
        " oauth_server_uri = 'http://polaris:8181/api/catalog/v1/oauth/tokens',"
        " vended_credentials = true, storage_endpoint = 'http://rustfs:9000/lake'"
    )
    return credentials


def run(csv_dir: Path, credentials: dict[str, str]) -> dict[str, Any]:
    results: dict[str, Any] = {}

    def record(name: str, value: Any) -> None:
        results[name] = value
        print(f"== {time.strftime('%H:%M:%S')} {name}: {json.dumps(value)[:900]}", flush=True)
        (HERE / "results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8", newline="\n")

    loaded = spark("load")
    rows, price = reference(csv_dir)
    record("load", {**compare(loaded), "csv": [str(rows), str(price)], "files": loaded["data_files"]})
    before = loaded["snapshots"][-1]

    record("add column", compare(spark("add_column")))
    record(
        "add column: new column visible",
        {
            "trino": attempt(lambda: trino(f"select count(discount) from {ICEBERG}")[0][0]),
            "clickhouse": attempt(lambda: clickhouse(f"select count(discount) from {CH_TABLE}")[0][0]),
            "clickhouse without subcolumn optimisation": attempt(
                lambda: clickhouse(f"select count(discount) from {CH_TABLE}", optimize_functions_to_subcolumns=0)[0][0]
            ),
        },
    )
    record("partition evolution", compare(spark("partition_change")))

    deleted = spark("delete")
    record("delete (merge-on-read)", {**compare(deleted), "delete_files": deleted["delete_files"]})
    record(
        "time travel to the load",
        {
            "trino": attempt(lambda: trino(f"select count(*) from {ICEBERG} for version as of {before}")[0][0]),
            "clickhouse": attempt(
                lambda: clickhouse(f"select count() from {CH_TABLE}", iceberg_snapshot_id=before)[0][0]
            ),
        },
    )

    compacted = spark("compact")
    record(
        "compaction",
        {**compare(compacted), "delete_files": compacted["delete_files"], "data_files": compacted["data_files"]},
    )
    cleaned = spark("remove_dangling_deletes")
    record(
        "remove dangling deletes",
        {**compare(cleaned), "delete_files": cleaned["delete_files"], "data_files": cleaned["data_files"]},
    )
    expired = spark("expire")
    record("expire snapshots", {**compare(expired), "snapshots_left": len(expired["snapshots"])})
    record(
        "time travel to an expired snapshot",
        {
            "trino": attempt(lambda: trino(f"select count(*) from {ICEBERG} for version as of {before}")[0][0]),
            "clickhouse": attempt(
                lambda: clickhouse(f"select count() from {CH_TABLE}", iceberg_snapshot_id=before)[0][0]
            ),
        },
    )

    record("delete by Trino", attempt(lambda: trino(f"delete from {ICEBERG} where order_id like '01%'")))
    record("read after the Trino delete", compare(spark("read")))
    record(
        "write by ClickHouse (read-only principal)",
        attempt(lambda: clickhouse(f"insert into {CH_TABLE} (order_id) values ('x')", allow_insert_into_iceberg=1)),
    )
    record(
        "restricted namespace",
        {
            "trino": attempt(lambda: trino("select count(*) from iceberg.restricted.order_customers")[0][0]),
            "clickhouse": attempt(lambda: clickhouse("select count() from lake.`restricted.order_customers`")[0][0]),
        },
    )
    record("vended keys of one table against the store", vended_scope(credentials["clickhouse"]))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv-dir", type=Path, required=True)
    parser.add_argument("--keep", action="store_true", help="leave the Compose project running")
    args = parser.parse_args()
    os.environ["OLIST_CSV_DIR"] = args.csv_dir.resolve().as_posix()
    credentials = start()
    try:
        run(args.csv_dir, credentials)
    finally:
        if not args.keep:
            compose("--profile", "engines", "--profile", "spark", "down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
