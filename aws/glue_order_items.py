"""Glue Spark job: Olist order items CSV in S3 -> cleaned Parquet (issue #520).

Job parameters:
    --input_path  s3://<bucket>/raw/order_items/
    --output_path s3://<bucket>/curated

Rejected rows go to <output_path>/quarantine/run_id=<JOB_RUN_ID>/, one prefix per run.

The transformation is plain PySpark; only main() needs Glue (`awsglue` exists only inside Glue).
"""

import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType, TimestampType

# Explicit schema: no second pass over the file to infer types, and the types cannot change with the data.
SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("order_item_id", IntegerType()),
        StructField("product_id", StringType()),
        StructField("seller_id", StringType()),
        StructField("shipping_limit_date", TimestampType()),
        StructField("price", DecimalType(10, 2)),
        StructField("freight_value", DecimalType(10, 2)),
    ]
)
KEY = ["order_id", "order_item_id"]


def read_order_items(spark: SparkSession, path: str) -> DataFrame:
    # enforceSchema=false: a file with other column names fails instead of being read by position.
    # A value that does not fit its type becomes NULL, and the row ends up in quarantine.
    return spark.read.schema(SCHEMA).option("header", True).option("enforceSchema", False).csv(path)


def split(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Returns (valid rows, quarantine rows). Every input row is in exactly one of them."""
    ok = (
        F.col("order_id").isNotNull()
        & F.col("order_item_id").isNotNull()
        & F.col("shipping_limit_date").isNotNull()
        & (F.col("price") > 0)
    )
    # NULL > 0 is NULL, and both filter(ok) and filter(~ok) would drop such a row.
    ok = F.coalesce(ok, F.lit(False))
    return df.filter(ok), df.filter(~ok)


def deduplicate(df: DataFrame) -> DataFrame:
    """One row per key: the latest shipping_limit_date wins, the other columns make the choice repeatable."""
    order = [
        F.col(c).desc_nulls_last() for c in ["shipping_limit_date", "price", "freight_value", "product_id", "seller_id"]
    ]
    window = Window.partitionBy(*KEY).orderBy(*order)
    return df.withColumn("rn", F.row_number().over(window)).filter(F.col("rn") == 1).drop("rn")


def main() -> None:
    from awsglue.context import GlueContext  # pyright: ignore[reportMissingImports]
    from awsglue.job import Job  # pyright: ignore[reportMissingImports]
    from awsglue.utils import getResolvedOptions  # pyright: ignore[reportMissingImports]

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "input_path", "output_path"])
    # Glue adds --JOB_RUN_ID itself; asking getResolvedOptions for it fails with a conflicting option.
    run_id = sys.argv[sys.argv.index("--JOB_RUN_ID") + 1]
    glue_context = GlueContext(SparkSession.builder.getOrCreate().sparkContext)
    spark = glue_context.spark_session
    log = glue_context.get_logger()
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    # Overwrite only the partitions present in this write, not the whole table.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    output = args["output_path"].rstrip("/")

    # cache(): several actions below (counts, writes) would otherwise read the CSV again each time.
    raw = read_order_items(spark, args["input_path"]).cache()
    valid, quarantine = split(raw)
    result = deduplicate(valid).withColumn("ship_month", F.date_format("shipping_limit_date", "yyyy-MM")).cache()

    n_in, n_quarantine, n_out = raw.count(), quarantine.count(), result.count()
    n_duplicates = n_in - n_quarantine - n_out
    log.info(f"rows: input={n_in} output={n_out} quarantine={n_quarantine} duplicates={n_duplicates}")

    # Quarantine first: if every row is bad, the rows are still there to look at.
    # One prefix per run: the Lambda starts a run per file, and a shared path would be overwritten by the next run
    # (partitionOverwriteMode=dynamic does not apply to an unpartitioned write). Same run id on a retry = same prefix.
    quarantine.write.mode("overwrite").parquet(f"{output}/quarantine/run_id={run_id}/")
    if n_out == 0:
        raise ValueError(f"no valid rows in {args['input_path']} (input={n_in}, quarantine={n_quarantine})")
    # repartition: all rows of a month go to one task, so one file per month instead of one per task and month.
    by_month = result.repartition("ship_month")
    by_month.write.mode("overwrite").partitionBy("ship_month").parquet(f"{output}/order_items/")

    job.commit()


# Glue runs the script as __main__; a local import for a check does not start anything.
if __name__ == "__main__":
    main()
