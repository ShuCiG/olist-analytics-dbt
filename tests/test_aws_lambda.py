"""The Lambda that starts the Glue job (aws/lambda_start_job.py, #521), with a stubbed Glue client."""

from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from aws import lambda_start_job

JOB = "olist-order-items"


def event(*keys: str) -> dict[str, Any]:
    return {"Records": [{"s3": {"bucket": {"name": "some-bucket"}, "object": {"key": key}}} for key in keys]}


@pytest.fixture
def glue(monkeypatch: pytest.MonkeyPatch) -> Iterator[Stubber]:
    client = boto3.client("glue", region_name="eu-central-1", aws_access_key_id="x", aws_secret_access_key="x")
    monkeypatch.setattr(lambda_start_job, "glue_client", lambda: client)
    monkeypatch.setenv("GLUE_JOB_NAME", JOB)
    with Stubber(client) as stubber:
        yield stubber
        stubber.assert_no_pending_responses()


def expect_run(glue: Stubber, path: str) -> None:
    glue.add_response("start_job_run", {"JobRunId": "jr_1"}, {"JobName": JOB, "Arguments": {"--input_path": path}})


def test_new_file_starts_the_job(glue: Stubber) -> None:
    expect_run(glue, "s3://some-bucket/raw/order_items/items.csv")
    assert lambda_start_job.handler(event("raw/order_items/items.csv"), None) == {"run_ids": ["jr_1"]}


def test_key_is_url_decoded(glue: Stubber) -> None:
    expect_run(glue, "s3://some-bucket/raw/order_items/items 2018=03.csv")
    lambda_start_job.handler(event("raw/order_items/items+2018%3D03.csv"), None)


@pytest.mark.parametrize("key", ["curated/order_items/part.csv", "raw/order_items/notes.txt", "raw/sellers/a.csv"])
def test_other_objects_are_ignored(glue: Stubber, key: str) -> None:
    # No response is queued: a call to Glue would fail the test.
    assert lambda_start_job.handler(event(key), None) == {"run_ids": []}


def test_glue_error_reaches_lambda(glue: Stubber) -> None:
    glue.add_client_error("start_job_run", service_error_code="ConcurrentRunsExceededException")
    with pytest.raises(ClientError, match="ConcurrentRunsExceededException"):
        lambda_start_job.handler(event("raw/order_items/items.csv"), None)
