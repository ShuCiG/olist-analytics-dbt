# APIs this project relies on. Not disabled on destroy: other things in the
# project use them too.
locals {
  services = toset([
    "analyticshub.googleapis.com",         # BigQuery sharing: listing of the marts (analytics_hub.tf)
    "bigquery.googleapis.com",             # warehouse (dlt, dbt, dashboard)
    "bigqueryconnection.googleapis.com",   # Cloud resource connections (on before Terraform; D90)
    "bigquerystorage.googleapis.com",      # Storage Read API (datacontract-cli)
    "billingbudgets.googleapis.com",       # budget below
    "cloudbilling.googleapis.com",         # billing account IAM (drift.tf)
    "cloudresourcemanager.googleapis.com", # project IAM, Terraform itself
    "cloudscheduler.googleapis.com",       # no job left since D179, off with #557
    "datacatalog.googleapis.com",          # policy tag taxonomy for column-level security (pii.tf)
    "iam.googleapis.com",                  # service accounts below
    "iamcredentials.googleapis.com",       # service account impersonation (wif.tf)
    "secretmanager.googleapis.com",        # GitHub token of the weekly dispatch (scheduler.tf)
    "serviceusage.googleapis.com",         # quota override below
    "storage.googleapis.com",              # state bucket
    "sts.googleapis.com",                  # OIDC token exchange (wif.tf)
    "workflowexecutions.googleapis.com",   # Scheduler starts the dispatch workflow (scheduler.tf)
    "workflows.googleapis.com",            # the dispatch workflow (scheduler.tf)
  ])

  # Enabled by Terraform, not adopted (imports.tf)
  services_added = toset([
    "sts.googleapis.com", "cloudbilling.googleapis.com", "datacatalog.googleapis.com",
    "analyticshub.googleapis.com", "cloudscheduler.googleapis.com", "secretmanager.googleapis.com", "workflowexecutions.googleapis.com", "workflows.googleapis.com",
  ])
}

resource "google_project_service" "this" {
  for_each = local.services

  service            = each.value
  disable_on_destroy = false
}
