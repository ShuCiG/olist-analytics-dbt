# GitHub workflow dispatcher (D95), idle since D179: the weekly Databricks run moved to
# GitHub's own schedule and its Cloud Scheduler job is gone. What is left, a Cloud
# Workflows workflow that reads a GitHub token from Secret Manager and calls the
# `workflow_dispatch` API, is to be removed with #557.
#
# The token's value never passes through Terraform (it would sit in the state):
# this file makes the empty secret, the owner added a version with gcloud.

locals {
  dispatch_region = "europe-west1"
}

resource "google_service_account" "github_dispatch" {
  account_id   = "github-dispatch"
  display_name = "github-dispatch"
  description  = "Cloud Scheduler + Workflows: starts the weekly GitHub workflows (D95)"
}

# Fine-grained GitHub token, this repository only, permission Actions: read and write
resource "google_secret_manager_secret" "github_dispatch_token" {
  secret_id = "github-dispatch-token"

  replication {
    user_managed {
      replicas {
        location = local.dispatch_region
      }
    }
  }

  depends_on = [google_project_service.this]
}

resource "google_secret_manager_secret_iam_member" "github_dispatch" {
  secret_id = google_secret_manager_secret.github_dispatch_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.github_dispatch.member
}

# Executions are started as github-dispatch; the workflow itself runs as it too
resource "google_project_iam_member" "github_dispatch_invoker" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = google_service_account.github_dispatch.member
}

resource "google_workflows_workflow" "github_dispatch" {
  name            = "github-dispatch"
  region          = local.dispatch_region
  description     = "workflow_dispatch of one weekly GitHub workflow on main (D95)"
  service_account = google_service_account.github_dispatch.id
  source_contents = file("${path.module}/workflows/github_dispatch.yaml")

  depends_on = [google_project_service.this]
}
