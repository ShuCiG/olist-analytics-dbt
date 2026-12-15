# AWS: Glue job and Lambda trigger for order items

`glue_order_items.py` reads the Olist order items CSV from S3 and writes cleaned Parquet (issue #520, D168).
`lambda_start_job.py` starts that job when a CSV lands in `raw/order_items/` (issue #521, D169).

```
upload -> S3 event -> Lambda -> glue:StartJobRun(--input_path=<the new file>)
```

```
s3://<bucket>/raw/order_items/   input CSV
s3://<bucket>/scripts/           the job script
s3://<bucket>/curated/order_items/ship_month=YYYY-MM/
s3://<bucket>/curated/quarantine/run_id=<Glue run id>/   rows with a null key or date, or price <= 0, one prefix per run
```

| Resource (eu-central-1, created with the AWS CLI) | Name |
|---|---|
| Glue job: 6.0, 2 x G.1X, timeout 10 min, no retries | `olist-order-items` |
| IAM role: `AWSGlueServiceRole` + the bucket | `olist-glue-job` |
| S3 bucket, public access blocked | `olist-aws-<account id>` |
| Lambda: Python 3.13, 128 MB, timeout 30 s, `GLUE_JOB_NAME` | `olist-start-glue` |
| IAM role: logs + `glue:StartJobRun` on that job | `olist-start-glue` |
| Bucket notification: `s3:ObjectCreated:*`, prefix `raw/order_items/`, suffix `.csv` | `order-items-csv` |
| Budget, 5 USD a month | `olist-monthly` |

Update the function after a change of the handler:

```bash
zip -j fn.zip aws/lambda_start_job.py
aws lambda update-function-code --function-name olist-start-glue --zip-file fileb://fn.zip
```

Limits:

- Each file is treated as a full export. A file with only part of a month replaces that whole month in the output.
- The job runs one at a time. An event that arrives during a run fails with `ConcurrentRunsExceededException` and
  Lambda retries it twice, about 1 and 2 minutes later. A run longer than about 3 minutes means a lost file: there
  is no dead-letter queue.

Run after a change of the script (`$B` = bucket name):

```bash
aws s3 cp aws/glue_order_items.py s3://$B/scripts/
aws glue start-job-run --job-name olist-order-items
aws glue get-job-runs --job-name olist-order-items --max-results 1
```

The row counts are one `rows: input=...` line in the log group `/aws-glue/jobs/error` (Glue sends the driver's
logger there, errors or not), stream = run id.

Spark UI for one run (event log to S3, then the run's "Spark UI" tab in the Glue console; it cannot be switched on
afterwards):

```bash
aws glue start-job-run --job-name olist-order-items \
  --arguments '{"--enable-spark-ui":"true","--spark-event-logs-path":"s3://<bucket>/spark-logs/"}'
```

Cost of the first three runs: 534 DPU-seconds, a few US cents (https://aws.amazon.com/glue/pricing/).

Delete everything:

```bash
aws lambda delete-function --function-name olist-start-glue
aws iam delete-role-policy --role-name olist-start-glue --policy-name olist-start-job
aws iam detach-role-policy --role-name olist-start-glue --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam delete-role --role-name olist-start-glue
aws glue delete-job --job-name olist-order-items
aws s3 rb s3://$B --force
aws iam delete-role-policy --role-name olist-glue-job --policy-name olist-bucket
aws iam detach-role-policy --role-name olist-glue-job --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
aws iam delete-role --role-name olist-glue-job
```
