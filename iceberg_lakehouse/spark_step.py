"""One Spark step of the spike, run by spark-submit inside the `spark` container.

Usage: spark_step.py <step>. Prints one line `RESULT <json>` that spike.py reads.
"""

import json
import os
import sys
from datetime import datetime, timezone  # the Spark image has Python 3.10

from pyspark.sql import SparkSession

TABLE = "lake.sales.order_items"


def session() -> SparkSession:
    builder = (
        SparkSession.builder.appName("iceberg-spike")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.catalog.lake.type", "rest")
        .config("spark.sql.catalog.lake.uri", "http://polaris:8181/api/catalog")
        .config("spark.sql.catalog.lake.warehouse", "lake")
        .config("spark.sql.catalog.lake.credential", os.environ["SPARK_CREDENTIAL"])
        .config("spark.sql.catalog.lake.scope", "PRINCIPAL_ROLE:ALL")
        .config("spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation", "vended-credentials")
    )
    return builder.getOrCreate()


def csv(spark: SparkSession, name: str):
    return spark.read.csv(f"/data/{name}", header=True)


def load(spark: SparkSession) -> None:
    spark.sql(
        f"create table {TABLE} (order_id string, order_item_id int, product_id string, seller_id string,"
        " shipping_limit_date timestamp, price decimal(12,2), freight_value decimal(12,2)) using iceberg"
        " partitioned by (months(shipping_limit_date))"
        " tblproperties ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    items = csv(spark, "olist_order_items_dataset.csv").selectExpr(
        "order_id",
        "cast(order_item_id as int) as order_item_id",
        "product_id",
        "seller_id",
        "cast(shipping_limit_date as timestamp) as shipping_limit_date",
        "cast(price as decimal(12,2)) as price",
        "cast(freight_value as decimal(12,2)) as freight_value",
    )
    items.writeTo(TABLE).append()
    spark.sql("create table lake.restricted.order_customers (order_id string, customer_id string) using iceberg")
    csv(spark, "olist_orders_dataset.csv").select("order_id", "customer_id").writeTo(
        "lake.restricted.order_customers"
    ).append()


def add_column(spark: SparkSession) -> None:
    spark.sql(f"alter table {TABLE} add column discount decimal(12,2)")


def partition_change(spark: SparkSession) -> None:
    """New spec for new data only, then rows written under it."""
    spark.sql(f"alter table {TABLE} add partition field bucket(4, seller_id)")
    spark.sql(
        f"insert into {TABLE} select concat('spike-', order_id), order_item_id, product_id, seller_id,"
        f" shipping_limit_date, price, freight_value, cast(1.00 as decimal(12,2)) from {TABLE}"
        " order by order_id, order_item_id limit 1000"
    )


def delete(spark: SparkSession) -> None:
    spark.sql(f"delete from {TABLE} where order_id like '00%'")


def compact(spark: SparkSession) -> None:
    spark.sql(
        "call lake.system.rewrite_data_files(table => 'sales.order_items',"
        " options => map('delete-file-threshold', '1', 'min-input-files', '1'))"
    ).collect()


def remove_dangling_deletes(spark: SparkSession) -> None:
    """A second rewrite pass that also drops delete files no data file needs any more."""
    spark.sql(
        "call lake.system.rewrite_data_files(table => 'sales.order_items',"
        " options => map('remove-dangling-deletes', 'true'))"
    ).collect()


def expire(spark: SparkSession) -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")  # noqa: UP017 (Python 3.10); a literal is required
    spark.sql(
        "call lake.system.expire_snapshots(table => 'sales.order_items',"
        f" older_than => timestamp '{now}', retain_last => 1)"
    ).collect()


def read(spark: SparkSession) -> None:
    pass


STEPS = {
    step.__name__: step
    for step in (load, add_column, partition_change, delete, compact, remove_dangling_deletes, expire, read)
}


def main() -> None:
    spark = session()
    STEPS[sys.argv[1]](spark)
    rows, price = spark.sql(f"select count(*), sum(price) from {TABLE}").collect()[0]
    facts = {
        "rows": rows,
        "price": str(price),
        "snapshots": [
            r[0] for r in spark.sql(f"select snapshot_id from {TABLE}.snapshots order by committed_at").collect()
        ],
        "data_files": spark.sql(f"select * from {TABLE}.data_files").count(),
        "delete_files": spark.sql(f"select * from {TABLE}.delete_files").count(),
    }
    print("RESULT " + json.dumps(facts), flush=True)


if __name__ == "__main__":
    main()
