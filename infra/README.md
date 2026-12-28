# infra — GCP as code

Terraform for the project's Google Cloud side (decision D46 in `docs/DECISIONS.md`):

| File | What |
|---|---|
| `datasets.tf` | 16 BigQuery datasets: prod (`raw`, `raw_staging`, `staging`, `intermediate`, `marts`, `seeds`, `snapshots`, `elementary`) and the same set for the Airflow DAG (`airflow_*`); time travel 48 h on the ones with person rows (`raw`, `raw_staging`, `intermediate`, `marts` and twins, D105) |
| `service_accounts.tf` | `dbt-runner`, `dashboard-reader`, `olist-ci` (no keys, see below) |
| `wif.tf` | Workload Identity Federation for GitHub Actions: pool, OIDC provider limited to this repo, one impersonation binding per account |
| `drift.tf` | `terraform-plan`: read-only account for the scheduled drift check (`.github/workflows/drift.yml`, D60) |
| `job_history.tf` | custom role `jobHistoryViewer` (`bigquery.jobs.listAll` only) for `dbt-runner`: the cost mart reads the project's job history (D71) |
| `pii.tf` | column-level security (D94): taxonomy `olist-pii` with policy tags `person_id` and `person_location`, Fine-Grained Reader for `dbt-runner`, `olist-ci` and the owner (`owner_member` in `terraform.tfvars`), custom role `policyTagUser` (attach tags to columns), dataset `pii_keys` with the secret behind `customer_key` (readable by `dbt-runner` and the owner), authorized function `pii_functions.customer_key` that `olist-ci` calls instead (D177) |
| `scheduler.tf` | idle dispatcher of GitHub workflows (D95), to be removed (#557): Cloud Workflows `github-dispatch` (`workflows/github_dispatch.yaml`), account `github-dispatch`, secret `github-dispatch-token` (value added with gcloud, never in the state). The weekly Databricks run is on GitHub's schedule (D179) |
| `iam_allowlist.yaml` | IAM bindings outside Terraform on purpose; the drift check fails on any other (D62) |
| `sa_keys.yaml` | Accounts that may hold a JSON key and where it is used; the drift check fails on older than 90 days or any other key (D63) |
| `iam.tf` | project roles and dataset read grants, additive (`*_iam_member`) |
| `cost.tf` | monthly billing budget with email alerts, BigQuery "query usage per day" quota |
| `apis.tf` | enabled APIs |
| `state.tf` | the GCS bucket that holds this configuration's state |
| `imports.tf` | adoption of the resources that were made by hand before Terraform |

Out of scope on purpose:
- **Service account keys.** A key made by Terraform is stored in the state in plain text. GitHub Actions needs none (`wif.tf`); the local Airflow stack and Streamlit use keys created in the console.
- **`ci_*` datasets.** Each lives for one PR CI run (`drop_isolated_datasets --target ci`).
- **Tables.** dlt and dbt own everything inside the datasets.

## The `customer_key` secret (once)

After the first apply of `pii.tf`, create the key inside BigQuery; its value never leaves it (D94):

```bash
bq query --use_legacy_sql=false --project_id=olist-analytics-dbt-472315   'create table pii_keys.customer_key as select to_hex(sha256(generate_uuid() || generate_uuid())) as secret'
```

The function `pii_functions.customer_key` reads this table, and BigQuery checks that when the function is made: on a
new project the first apply fails at the function, so create the table and apply again.

Replacing it changes every `customer_key` in the next build (fine for the dashboard, which reads the key and its
join partner from the same build).

## Run

Uses your own Google account through Application Default Credentials. The CI and dbt service accounts hold no IAM or billing rights; PR CI runs `fmt`, `validate` and `terraform test`. A daily workflow plans against live GCP as the read-only `terraform-plan` account and emails on drift (D60, `docs/RUNNING.md`); it never applies. Its second job compares the live IAM with the state and `iam_allowlist.yaml`, which a plan can't do for additive grants (D62); the third flags old or unexpected service account keys (D63).

```bash
gcloud auth login --update-adc
gcloud auth application-default set-quota-project olist-analytics-dbt-472315
cd infra
cp terraform.tfvars.example terraform.tfvars   # billing account ID
terraform init
terraform plan                                 # expected: No changes
terraform apply
```

## Tests

`terraform test` (`tests/policy.tftest.hcl`) plans the configuration on mock providers. It needs no credentials and makes no GCP calls; CI runs it on every PR. It checks the code, not the live project; the daily drift check (`drift.yml`) or a local `terraform plan` does that. It asserts:
- the datasets are exactly the prod layers plus their `airflow_` twins, all in EU, with no default table or partition expiry;
- dataset grants are read-only (`dataViewer`), no service account holds a basic role (`owner`, `editor`, `viewer`), and `olist-ci` has only `bigquery.user` and reads no `elementary` or `airflow_*` dataset (D45);
- `dashboard-reader` can read the dataset that the dashboard's data usage agreement points to (consumer → contract server → dataset);
- the daily query quota stays within the free tier, the budget has thresholds, the state bucket is versioned and private;
- GitHub can impersonate only `dbt-runner` (from the `prod` environment), `olist-ci` (from pull requests), `terraform-plan` (from the `drift-check` environment) and `dataset-janitor` (from the `janitor` environment, D137), by exact subjects of this repository; the provider accepts tokens of this repository only and environment tokens from `main` only; no project-level impersonation roles;
- `terraform-plan` holds viewer-type roles only and reads only the state bucket and the billing account.
- `jobHistoryViewer` holds `bigquery.jobs.listAll` only, and only `dbt-runner` holds it.
- `github-dispatch` holds `workflows.invoker` and read access to its one secret.

`tests/test_infra.py` (pytest) covers what `terraform test` can't see: there are no service account key resources and no secret versions (values), and every dataset and bucket has `prevent_destroy`.

```bash
cd infra && terraform init -backend=false && terraform test
```

## First run (bootstrap, done once)

The state bucket is declared here too, so the very first run had no bucket to keep its state in:

1. Write `local_override.tf` with `terraform { backend "local" {} }`, then run `terraform init` and `terraform apply`. This imports everything in `imports.tf` and creates the bucket.
2. Delete `local_override.tf` and run `terraform init -migrate-state` to move the state into the bucket.
3. Run `terraform plan`. It should report `No changes`.

`cloudresourcemanager` and `iam` APIs had to be enabled by hand first (`gcloud services enable`): the provider needs them to read the rest.

## Airflow datasets and drift

The Airflow reset (`dbt run-operation drop_isolated_datasets --target airflow`) empties the `airflow_*` datasets (drops every table and view) instead of dropping them. So the datasets and the dashboard's read grant on `airflow_marts` survive a reset, and the next `plan` stays clean.
