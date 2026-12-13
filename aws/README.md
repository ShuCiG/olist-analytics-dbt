# AWS Glue job: order items

`glue_order_items.py` reads the Olist order items CSV from S3 and writes cleaned Parquet (issue #520, D168).

```
s3://<bucket>/raw/order_items/   input CSV
s3://<bucket>/scripts/           the job script
s3://<bucket>/curated/order_items/ship_month=YYYY-MM/
s3://<bucket>/curated/quarantine/    rows with a null key or date, or price <= 0
```

| Resource (eu-central-1, created with the AWS CLI) | Name |
|---|---|
| Glue job: 6.0, 2 x G.1X, timeout 10 min, no retries | `olist-order-items` |
| IAM role: `AWSGlueServiceRole` + the bucket | `olist-glue-job` |
| S3 bucket, public access blocked | `olist-aws-<account id>` |
| Budget, 5 USD a month | `olist-monthly` |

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
aws glue delete-job --job-name olist-order-items
aws s3 rb s3://$B --force
aws iam delete-role-policy --role-name olist-glue-job --policy-name olist-bucket
aws iam detach-role-policy --role-name olist-glue-job --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
aws iam delete-role --role-name olist-glue-job
```
