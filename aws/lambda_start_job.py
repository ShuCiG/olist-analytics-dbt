"""AWS Lambda: a new order items CSV in S3 starts the Glue job (issue #521).

Trigger: S3 "object created" on raw/order_items/*.csv. Environment: GLUE_JOB_NAME.
The function only starts the job and returns; it does not wait for the result.
"""

import functools
import logging
import os
import urllib.parse
from typing import Any

import boto3

PREFIX = "raw/order_items/"

log = logging.getLogger()
log.setLevel(logging.INFO)


# Cached: a warm Lambda instance reuses the client instead of creating one per event.
@functools.cache
def glue_client() -> Any:
    return boto3.client("glue")


def new_files(event: dict[str, Any]) -> list[str]:
    """s3:// paths of the order items files named in an S3 event."""
    paths = []
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        # Keys arrive URL-encoded in S3 events: a space is "+", "=" is "%3D".
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        if key.startswith(PREFIX) and key.endswith(".csv"):
            paths.append(f"s3://{bucket}/{key}")
        else:
            log.info("ignored: %s", key)
    return paths


def handler(event: dict[str, Any], context: object) -> dict[str, list[str]]:
    run_ids = []
    for path in new_files(event):
        # Errors are not caught: S3 invokes asynchronously, so Lambda retries a failed event twice.
        run = glue_client().start_job_run(JobName=os.environ["GLUE_JOB_NAME"], Arguments={"--input_path": path})
        log.info("started %s for %s", run["JobRunId"], path)
        run_ids.append(run["JobRunId"])
    return {"run_ids": run_ids}
