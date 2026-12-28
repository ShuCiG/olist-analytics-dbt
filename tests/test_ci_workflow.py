"""CI workflow guards: every job is watched by the failure email, a broken alert setup
fails loudly, and the prod identity never reaches a PR job."""

import http.client
import importlib.util
import json
import re
import smtplib
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "ci-cd.yml"

_spec = importlib.util.spec_from_file_location("notify_failure", ROOT / ".github" / "scripts" / "notify_failure.py")
assert _spec and _spec.loader
notify_failure = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(notify_failure)


_spec = importlib.util.spec_from_file_location("changed_paths", ROOT / ".github" / "scripts" / "changed_paths.py")
assert _spec and _spec.loader
changed_paths = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(changed_paths)


def _jobs() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]


def test_notify_failure_needs_every_job() -> None:
    jobs = _jobs()
    watched = set(jobs["notify-failure"]["needs"])
    missing = set(jobs) - watched - {"notify-failure"}
    assert not missing, f"add to notify-failure `needs`, or its failures send no email: {sorted(missing)}"
    assert watched <= set(jobs), f"unknown jobs in notify-failure `needs`: {sorted(watched - set(jobs))}"


def test_elementary_report_does_not_block_deploy() -> None:
    steps = {s.get("id"): s for s in _jobs()["deploy-prod"]["steps"]}
    assert steps["edr"]["continue-on-error"] is True


def test_prod_elementary_step_keeps_history_and_a_full_fallback() -> None:
    steps = [s.get("name", "") for s in _jobs()["deploy-prod"]["steps"]]
    step = _jobs()["deploy-prod"]["steps"][steps.index("dbt run (Elementary tables, target prod)")]
    assert steps.index("Download prod manifest (last prod deploy)") < steps.index(step["name"])
    assert "--full-refresh" not in step["run"], "Elementary's tables hold the run and test history (D38)"
    assert "--select package:elementary\n" in step["run"], "no prod manifest: all of Elementary's models must run"


def test_prod_build_is_slim_only_on_a_trusted_baseline() -> None:
    steps = _jobs()["deploy-prod"]["steps"]
    names = [s.get("name", "") for s in steps]
    scope = steps[names.index("Build scope")]
    build = steps[names.index("dbt build (target prod)")]
    assert names.index("Download prod manifest (last prod deploy)") < names.index("Build scope") < names.index(build["name"])
    # Each of these must force a full build (D66)
    for condition in ("prod-state/manifest.json", "$MANUAL", "$ORDERS_LOADED", "$LABELS_LOADED", "$HOLIDAYS_LOADED", "$WEATHER_LOADED", "$FX_LOADED", "uv.lock"):
        assert condition in scope["run"], f"full-build condition missing: {condition}"
    # A failed deploy since the baseline may have loaded rows it never built (#462)
    assert 'failed_deploys.py "$BASELINE_RUN"' in scope["run"]
    assert "steps.baseline.outputs.run_id" in scope["env"]["BASELINE_RUN"]
    assert "steps.ingest.outputs.orders_loaded" in scope["env"]["ORDERS_LOADED"]
    assert "steps.ingest.outputs.labels_loaded" in scope["env"]["LABELS_LOADED"]
    assert "steps.ingest.outputs.holidays_loaded" in scope["env"]["HOLIDAYS_LOADED"]
    assert "steps.ingest.outputs.weather_loaded" in scope["env"]["WEATHER_LOADED"]
    assert "steps.ingest.outputs.fx_loaded" in scope["env"]["FX_LOADED"]
    assert "--select state:modified+ --state ../prod-state" in build["run"]
    assert '[ "$SCOPE" = slim ]' in build["run"], "the full build must stay the default"
    checkout = steps[0]
    assert checkout["with"]["fetch-depth"] == 0, "uv.lock is diffed against the last deploy's commit"


def test_prod_job_costs_step_runs_every_deploy_after_the_build() -> None:
    steps = _jobs()["deploy-prod"]["steps"]
    names = [s.get("name", "") for s in steps]
    build = steps[names.index("dbt build (target prod)")]
    costs = steps[names.index("dbt build (job costs, target prod)")]
    # After the build: the job history must already hold the deploy's jobs (D71)
    assert names.index(build["name"]) < names.index(costs["name"]) < names.index("dbt docs generate")
    assert "+fct_dbt_job_costs" in build["run"].split("args=(", 1)[1].split(")", 1)[0], "the main build leaves the cost mart out"
    assert "--select +fct_dbt_job_costs" in costs["run"]
    assert "if" not in costs and "state:modified" not in costs["run"], "new jobs are new data: build it on every deploy"
    assert "--full-refresh" not in costs["run"] and "FULL_REFRESH" not in costs["run"], "its rows outlive the 180-day job history"
    # BigQuery refuses to list the tables of `region-eu` (INFORMATION_SCHEMA): the catalog fails on that source
    docs = steps[names.index("dbt docs generate")]
    assert "--exclude source:bigquery" in docs["run"]


def test_docs_catalog_is_partial_only_on_a_slim_deploy_with_a_baseline() -> None:
    steps = _jobs()["deploy-prod"]["steps"]
    names = [s.get("name", "") for s in steps]
    docs = steps[names.index("dbt docs generate")]
    # Each of these must force the full catalog (D77)
    for condition in ('"$SCOPE" != slim', "../prod-state/catalog.json", '"$NEW_COLUMNS" != \'{}\'', '"$REMOVED_COLUMNS" != \'{}\''):
        assert condition in docs["run"], f"full-catalog condition missing: {condition}"
    assert "steps.scope.outputs.scope" in docs["env"]["SCOPE"]
    assert "steps.ingest.outputs.new_columns" in docs["env"]["NEW_COLUMNS"]
    assert "steps.ingest.outputs.removed_columns" in docs["env"]["REMOVED_COLUMNS"]
    full, partial = docs["run"].split("exit 0", 1)
    assert "--static" in full, "the full path writes the docs page itself"
    assert "--select state:modified+ --state ../prod-state" in partial and "--empty-catalog" in partial
    assert "docs_catalog.py" in partial
    upload = steps[names.index("Upload prod manifest (state for slim CI)")]
    assert "transform/target/catalog.json" in upload["with"]["path"], "the next slim deploy's baseline catalog"


def test_pr_comments_never_meet_pr_code() -> None:
    jobs = _jobs()
    steps = jobs["dbt-build-bigquery"]["steps"]
    names = [s.get("name", "") for s in steps]
    cost = steps[names.index("BigQuery cost of this run")]
    # After the build (its jobs are in the history), before the datasets go; a report never fails the PR (D72)
    assert names.index("dbt build (target ci)") < names.index(cost["name"]) < names.index("Drop CI datasets")
    assert cost["continue-on-error"] is True
    # Right after the build (its run_results.json), also after failed tests; before the cost step (counts its bytes) (D73)
    diff = steps[names.index("Data diff vs prod")]
    assert names.index("dbt build (target ci)") < names.index(diff["name"]) < names.index(cost["name"])
    assert diff["continue-on-error"] is True and diff["if"] == "${{ !cancelled() && steps.prod-state.outputs.slim == 'true' }}"
    # Right after the build, before the data diff: its run-operation overwrites the manifest the impact reads (D101)
    impact = steps[names.index("Column impact")]
    assert names.index("dbt build (target ci)") + 1 == names.index(impact["name"]) and names.index(impact["name"]) + 1 == names.index(diff["name"])
    assert impact["continue-on-error"] is True and impact["if"] == diff["if"]
    upload = steps[names.index("Upload PR comments")]
    assert all(name in upload["with"]["path"] for name in ("ci-cost.md", "data-diff.md", "column-impact.md"))
    job = jobs["pr-comments"]
    # No column changed: an earlier comment is updated, no new one is opened
    post = job["steps"][0]["run"]
    assert "for file in column-impact.md data-diff.md ci-cost.md" in post and "<!-- update-only -->" in post
    assert job["needs"] == "dbt-build-bigquery" and "result != 'skipped'" in job["if"]
    assert job["permissions"] == {"actions": "read", "pull-requests": "write"}
    # The token that writes PR comments runs no code of the PR
    assert not [s for s in job["steps"] if "uses" in s], "no checkout or action in the comment job"


def test_pr_write_token_never_meets_pr_code() -> None:
    """A job that may write PR comments has no checkout or action step (#468)."""
    jobs = _jobs()
    writers = {name for name, job in jobs.items() if (job.get("permissions") or {}).get("pull-requests") == "write"}
    assert writers == {"pr-comments", "tsql-parity-comment"}
    for name in writers:
        assert not [s for s in jobs[name]["steps"] if "uses" in s], f"{name}: no checkout or action"
    assert "pull-requests" not in jobs["tsql-parity"]["permissions"]
    comment = jobs["tsql-parity-comment"]
    assert comment["needs"] == "tsql-parity" and "needs.tsql-parity.result != 'skipped'" in comment["if"]
    assert "--name tsql-parity-report" in comment["steps"][0]["run"]


def _secrets(job: dict) -> set[str]:
    return set(re.findall(r"secrets\.(\w+)", yaml.safe_dump(job)))


MAIN_ONLY = "github.ref == 'refs/heads/main'"
PROD_SA = "dbt-runner@"
CI_SA = "olist-ci@"


def _gcp_auth(job: dict) -> list[dict]:
    return [s for s in job.get("steps", []) if s.get("uses", "").startswith("google-github-actions/auth@")]


def test_run_time_trend_is_exported_from_prod_after_the_marts_and_cannot_block_the_deploy() -> None:
    steps = _jobs()["deploy-prod"]["steps"]
    names = [s.get("name", "") for s in steps]
    export = steps[names.index("Static dashboard run time trend")]
    costs = names.index("dbt build (job costs, target prod)")
    assert "fct_run_duration_daily" in steps[costs]["run"], "rebuilt on slim deploys too"
    assert costs < names.index("Prepare docs site") < names.index(export["name"])
    assert export["env"]["DASHBOARD_BACKEND"] == "bigquery"
    assert export["continue-on-error"] is True


def test_static_dashboard_is_built_without_bigquery_and_published_by_the_deploy() -> None:
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    build = jobs["dbt-build"]
    assert "id-token" not in build.get("permissions", {}), "the DuckDB job holds no GCP identity"
    runs = [step.get("run", "") for step in build["steps"]]
    assert any("dashboard/static_site/export_site.py" in run for run in runs)
    uploads = [s for s in build["steps"] if s.get("with", {}).get("name") == "static-dashboard"]
    assert len(uploads) == 1
    (prepare,) = [s for s in jobs["deploy-prod"]["steps"] if s.get("name") == "Prepare docs site"]
    assert "--name static-dashboard --dir _site/dashboard" in prepare["run"]
    assert "dbt-build" in jobs["deploy-prod"]["needs"]


def test_slim_ci_builds_no_elementary_artifact_tables() -> None:
    # D103: each of the nine artifact tables, with the views on it (`+`), is left out
    steps = _jobs()["dbt-build-bigquery"]["steps"]
    run = next(s["run"] for s in steps if s.get("name") == "dbt run (Elementary tables, target ci)")
    assert "--select package:elementary" in run
    excluded = run.split("--exclude", 1)[1].split()
    assert sorted(excluded) == sorted(
        f"dbt_{name}+"
        for name in ("columns", "exposures", "groups", "metrics", "models", "seeds", "snapshots", "sources", "tests")
    )


def test_no_gcp_key_secrets() -> None:
    # Keys were replaced by Workload Identity Federation (D57)
    for name, job in _jobs().items():
        assert not {s for s in _secrets(job) if s.startswith("GCP_SA_KEY")}, f"{name} reads a GCP key secret"
        for step in _gcp_auth(job):
            assert "credentials_json" not in step["with"], f"{name}: authenticate with workload_identity_provider"


def test_gcp_auth_uses_federation() -> None:
    jobs = _jobs()
    users = {name for name, job in jobs.items() if _gcp_auth(job)}
    assert users == {"dbt-build-bigquery", "gdpr-deletion-bigquery", "deploy-prod"}
    for name in users:
        (step,) = _gcp_auth(jobs[name])
        assert step["with"]["workload_identity_provider"] == "${{ env.GCP_WIF_PROVIDER }}"
        assert jobs[name]["permissions"].get("id-token") == "write", f"{name} needs id-token: write for OIDC"


def test_prod_identity_only_in_main_job_behind_environment() -> None:
    jobs = _jobs()
    holders = {name for name, job in jobs.items() if PROD_SA in yaml.safe_dump(job)}
    assert holders == {"deploy-prod"}
    environment = jobs["deploy-prod"]["environment"]
    # GCP trusts dbt-runner only for the prod environment's OIDC subject (infra/wif.tf)
    assert (environment["name"] if isinstance(environment, dict) else environment) == "prod"
    assert MAIN_ONLY in jobs["deploy-prod"]["if"]


def test_pr_jobs_use_ci_identity_only() -> None:
    for name, job in _jobs().items():
        if MAIN_ONLY in str(job.get("if", "")):
            continue
        assert PROD_SA not in yaml.safe_dump(job), f"{name} runs on PRs: use olist-ci"
    (step,) = _gcp_auth(_jobs()["dbt-build-bigquery"])
    assert step["with"]["service_account"].startswith(CI_SA)


def test_notify_failure_runs_base_branch_code_on_prs() -> None:
    checkout = _jobs()["notify-failure"]["steps"][0]
    assert checkout["uses"].startswith("actions/checkout@")
    assert checkout["with"]["ref"].startswith("${{ github.event.pull_request.base.sha")


@pytest.mark.parametrize(
    ("paths", "build"),
    [
        (["README.md", "docs/DECISIONS.md", "airflow/README.md"], False),
        ([".github/ISSUE_TEMPLATE/task.yml", ".github/pull_request_template.md"], False),
        # README screenshots
        (["README.md", "docs/images/dashboard-costs.png"], False),
        (["dashboard/app.py", "docs/images/dashboard-costs.png"], True),
        # dbt docs blocks: dbt docs reads them
        (["transform/models/_docs.md"], True),
        (["README.md", "transform/models/marts/fct_orders.sql"], True),
        (["docs/RUNNING.md", ".github/workflows/ci-cd.yml"], True),
        (["uv.lock"], True),
        ([], True),
    ],
)
def test_needs_build(paths: list[str], build: bool) -> None:
    assert changed_paths.needs_build(paths) is build


# Jobs that cost BigQuery bytes or minutes of image builds; they and their
# dependants skip when `changes` says docs only
GATED = {
    "dbt-project-evaluator", "airflow-dags", "fault-injection", "dbt-build", "dbt-build-bigquery",
    "gdpr-deletion-bigquery", "deploy-prod",
}


def test_expensive_jobs_skip_docs_only_changes() -> None:
    jobs = _jobs()
    for name in GATED:
        needs = jobs[name]["needs"]
        assert "changes" in ([needs] if isinstance(needs, str) else needs), name
        assert "needs.changes.outputs.code == 'true'" in jobs[name]["if"], name
    for name in ("deploy-docs", "publish-airflow-image"):
        assert jobs[name]["needs"] == "deploy-prod"


@pytest.mark.parametrize(
    ("paths", "deletion"),
    [
        (["transform/macros/deletion_requests.sql"], True),
        (["README.md", "ingestion/pipeline.py"], True),
        (["transform/macros/customer_key.sql"], True),
        (["transform/models/marts/fct_orders.sql", ".github/workflows/ci-cd.yml"], False),
        ([], True),
    ],
)
def test_deletion_job_runs_when_deletion_code_changes(paths: list[str], deletion: bool) -> None:
    assert changed_paths.touches_deletion(paths) is deletion


def test_deletion_job_deletes_only_from_its_own_datasets() -> None:
    job = _jobs()["gdpr-deletion-bigquery"]
    env = job["env"]
    assert env["DBT_CI_SCHEMA"].startswith("ci_")
    # Its own raw and request table, under the datasets the cleanup drops (suffix _raw)
    assert env["DBT_RAW_SCHEMA"] == env["DBT_CI_SCHEMA"] + "_raw"
    assert env["OLIST_DELETION_REQUESTS"] == env["DBT_RAW_SCHEMA"] + ".deletion_requests"
    assert env["DBT_CI_SCHEMA"] != _jobs()["dbt-build-bigquery"]["env"]["DBT_CI_SCHEMA"]
    runs = [s.get("run", "") for s in job["steps"]]
    assert all("--target ci" in r for r in runs if "dbt " in r and "dbt deps" not in r)
    assert job["steps"][-1]["if"] == "always()" and "drop_isolated_datasets" in runs[-1]
    (step,) = _gcp_auth(job)
    assert step["with"]["service_account"].startswith(CI_SA)


def test_loads_after_a_deletion_request_require_the_request_table() -> None:
    jobs = _jobs()
    steps = {s.get("name"): s for s in jobs["gdpr-deletion-bigquery"]["steps"]}
    assert steps["Load the rest (dlt → BigQuery)"]["env"]["OLIST_DELETION_REQUESTS_REQUIRED"] == "bigquery"
    # Before the request the job has no table yet
    assert "env" not in steps["Load raw up to 2018-06 (dlt → BigQuery)"]
    # Prod needs no variable: its deletion_log makes the table required after the first apply.
    # The loader's failure must fail the step, not be swallowed by `| tee`: explicit bash = pipefail
    ingest = {s.get("id"): s for s in jobs["deploy-prod"]["steps"]}["ingest"]
    assert "| tee ingest.log" in ingest["run"]
    # The status line is parsed once outside $(...), so a non-JSON last line fails the step (#474)
    assert "status=$(tail -n 1 ingest.log | jq -ce .)" in ingest["run"]
    assert "tail -n 1 ingest.log | jq" not in ingest["run"].split("jq -ce .)", 1)[1]
    assert jobs["deploy-prod"]["defaults"]["run"]["shell"] == "bash"


def test_deploy_applies_deletion_requests_before_the_load_and_checks_after_the_build() -> None:
    steps = _jobs()["deploy-prod"]["steps"]
    names = [s.get("name", "") for s in steps]
    apply = steps[names.index("Apply pending deletion requests (target prod)")]
    check = steps[names.index("Check the applied deletion requests (target prod)")]
    # Before the load: the loader leaves out only people whose rows apply has deleted
    assert names.index("dbt deps") < names.index(apply["name"]) < names.index("Ingest raw data (dlt → BigQuery)")
    assert "apply_deletion_requests --target prod" in apply["run"]
    # No marker line must fail the step, not read as "nothing applied"
    assert 'echo "applied=$applied"' in apply["run"] and "exit 1" in apply["run"]
    # An apply forces the full build (a slim one would leave the tables built from raw stale)
    scope = steps[names.index("Build scope")]
    assert scope["env"]["DELETIONS_APPLIED"] == "${{ steps.deletions.outputs.applied }}"
    assert '"$DELETIONS_APPLIED" != 0' in scope["run"]
    assert names.index("dbt build (target prod)") < names.index(check["name"])
    assert check["if"] == "steps.deletions.outputs.applied != '0'"
    assert "check_deletion_requests --target prod --args '{applied_only: true}'" in check["run"]
    # No person id may reach the workflow: the request is made outside it
    inputs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))[True]["workflow_dispatch"]["inputs"]
    assert set(inputs) == {"full_refresh"}


def test_deletion_job_applies_once() -> None:
    steps = {s.get("name"): s for s in _jobs()["gdpr-deletion-bigquery"]["steps"]}
    run = steps["Request, check fails, apply"]["run"]
    assert "DELETIONS_APPLIED=1$" in run and "DELETIONS_APPLIED=0$" in run
    assert "applied_only: true" in steps["Check the deletion"]["run"]


def test_required_checks_are_not_path_filtered() -> None:
    # A workflow-level paths filter never starts the run: required checks hang on "Expected"
    on = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))[True]  # YAML 1.1 reads `on` as True
    for event in ("pull_request", "push"):
        assert not {"paths", "paths-ignore"} & set(on[event]), event


GOOD_URI ="smtp://user%40gmail.com:pw@smtp.gmail.com:587?disable_ssl=true"


@pytest.mark.parametrize(
    ("to", "uri", "reason"),
    [
        ([], GOOD_URI, "ALERT_EMAILS"),
        (["a@example.com"], "", "not set"),
        # Secret pasted with its .env name: no host, smtplib would never connect
        (["a@example.com"], f"SMTP_CONN={GOOD_URI}", "not an smtp://"),
        (["a@example.com"], "user:pw@smtp.gmail.com", "not an smtp://"),
    ],
)
def test_config_error(to: list[str], uri: str, reason: str) -> None:
    error = notify_failure.config_error(to, uri)
    assert error and reason in error


def test_config_ok() -> None:
    assert notify_failure.config_error(["a@example.com"], GOOD_URI) is None


def test_main_exits_1_without_secret(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_RUN_ID", "1")
    monkeypatch.setenv("ALERT_EMAILS", "a@example.com")
    monkeypatch.delenv("SMTP_CONN", raising=False)
    with pytest.raises(SystemExit) as exc:
        notify_failure.main()
    assert exc.value.code == 1
    assert "::error::" in capsys.readouterr().out


def test_send_retries_transient_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []

    def flaky(*_args: object) -> None:
        calls.append(1)
        if len(calls) < 3:
            raise OSError("connection reset")

    waits: list[float] = []
    monkeypatch.setattr(notify_failure, "send_once", flaky)
    notify_failure.send(GOOD_URI, ["a@example.com"], "s", "<p>x</p>", sleep=waits.append)
    assert len(calls) == 3 and waits == [10, 30]


def test_send_gives_up_after_the_last_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    def down(*_args: object) -> None:
        raise smtplib.SMTPServerDisconnected("gone")

    monkeypatch.setattr(notify_failure, "send_once", down)
    with pytest.raises(smtplib.SMTPServerDisconnected):
        notify_failure.send(GOOD_URI, ["a@example.com"], "s", "<p>x</p>", sleep=lambda _s: None)


def test_send_does_not_retry_a_refused_login(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []

    def refused(*_args: object) -> None:
        calls.append(1)
        raise smtplib.SMTPAuthenticationError(535, b"bad credentials")

    monkeypatch.setattr(notify_failure, "send_once", refused)
    with pytest.raises(smtplib.SMTPAuthenticationError):
        notify_failure.send(GOOD_URI, ["a@example.com"], "s", "<p>x</p>", sleep=lambda _s: None)
    assert len(calls) == 1


def test_failed_jobs_names_timed_out_and_cancelled_jobs_without_their_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    jobs = [
        {"name": "lint", "conclusion": "success", "steps": []},
        {"name": "build", "conclusion": "timed_out", "id": 1, "html_url": "u1", "steps": [{"name": "dbt", "conclusion": "cancelled"}]},
        {"name": "deploy", "conclusion": "cancelled", "id": 2, "html_url": "u2", "steps": []},
    ]

    def api(path: str) -> str:
        if path.endswith("/logs"):
            raise http.client.IncompleteRead(b"partial")
        return json.dumps({"jobs": jobs})

    monkeypatch.setattr(notify_failure, "gh_api", api)
    found = notify_failure.failed_jobs("o/r", "9", {})
    assert [(j.name, j.steps) for j in found] == [("build", ["dbt"]), ("deploy", [])]
    assert "IncompleteRead" in found[0].html


def test_main_sends_a_short_email_when_the_api_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_RUN_ID", "42")
    monkeypatch.setenv("ALERT_EMAILS", "a@example.com")
    monkeypatch.setenv("SMTP_CONN", GOOD_URI)

    def api_down(_path: str) -> str:
        raise TimeoutError("read timed out")

    sent: list[tuple[str, str]] = []
    monkeypatch.setattr(notify_failure, "gh_api", api_down)
    monkeypatch.setattr(notify_failure, "send", lambda _uri, _to, subject, html: sent.append((subject, html)))
    notify_failure.main()
    ((subject, html),) = sent
    assert "FAILED: run 42" in subject
    assert "https://github.com/owner/repo/actions/runs/42" in html and "TimeoutError" in html


DATABRICKS = ROOT / ".github" / "workflows" / "databricks.yml"


def _databricks() -> dict:
    return yaml.safe_load(DATABRICKS.read_text(encoding="utf-8"))


def test_databricks_runs_on_main_only() -> None:
    # The service principal's secret is in environment databricks-ci (main only, D58):
    # no pull_request trigger, so PR code never runs next to it
    workflow = _databricks()
    triggers = workflow[True]  # PyYAML reads the `on:` key as boolean True
    # Weekly on GitHub's schedule, no GCP needed (D179)
    assert set(triggers) == {"schedule", "workflow_dispatch"}
    assert triggers["schedule"] == [{"cron": "17 6 * * 1"}]
    job = workflow["jobs"]["dbt-build-databricks"]
    assert job["environment"] == "databricks-ci"
    assert MAIN_ONLY in job["if"]
    holders = {name for name, j in workflow["jobs"].items() if "DATABRICKS_CLIENT_SECRET" in _secrets(j)}
    assert holders == {"dbt-build-databricks"}


def test_databricks_cleans_up_and_alerts() -> None:
    jobs = _databricks()["jobs"]
    steps = {s.get("name"): s for s in jobs["dbt-build-databricks"]["steps"]}
    # Even after a failed build; skipped only when the warehouse never came up (nothing created, D78)
    assert steps["Drop CI schemas"]["if"] == "always() && steps.warehouse.outputs.available == 'true'"
    # The Python model's notebooks of this run (D81), deleted like its schemas
    assert steps["Delete Python model notebooks"]["if"] == steps["Drop CI schemas"]["if"]
    assert "DBT_CI_SCHEMA" in steps["Delete Python model notebooks"]["run"]
    assert steps["Drop guard refuses non-CI schemas"]["env"]["DBT_CI_SCHEMA"] == "marts_guard_check"
    assert jobs["dbt-build-databricks"]["env"]["DBT_CI_SCHEMA"].startswith("ci_")
    assert set(jobs["notify-failure"]["needs"]) == set(jobs) - {"notify-failure"}


@pytest.mark.parametrize("workflow", [WORKFLOW, DATABRICKS], ids=lambda p: p.name)
def test_drop_guard_step_matches_the_refusal_text(workflow: Path) -> None:
    # An auth or network failure also exits non-zero: the step must see the macro's own message (#487)
    macro = (ROOT / "transform" / "macros" / "drop_isolated_datasets.sql").read_text(encoding="utf-8")
    steps = [s for j in yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"].values() for s in j.get("steps", [])]
    (step,) = [s for s in steps if str(s.get("name", "")).startswith("Drop guard refuses")]
    assert "is outside target" in macro
    assert 'grep -q "is outside target"' in step["run"]


def test_databricks_checks_both_contracts() -> None:
    # D64: input contract on the fresh load (before dbt), output contract on the build
    job = _databricks()["jobs"]["dbt-build-databricks"]
    names = [s.get("name") for s in job["steps"]]

    def step(contract: str) -> int:
        (i,) = [i for i, s in enumerate(job["steps"]) if f"{contract}.odcs.yaml --server databricks-ci" in s.get("run", "")]
        return i

    assert names.index("Ingest raw data (dlt → Databricks)") < step("olist-raw") < names.index("dbt deps")
    assert names.index("dbt build (target databricks_ci)") < step("olist-marts") < names.index("Drop CI schemas")
    # The server's ${VAR} references are filled by the job, in the job's catalog
    for contract in ("olist-raw", "olist-marts"):
        doc = yaml.safe_load((ROOT / "data-product" / "contracts" / f"{contract}.odcs.yaml").read_text(encoding="utf-8"))
        (server,) = [s for s in doc["servers"] if s["server"] == "databricks-ci"]
        assert server["catalog"] == job["env"]["DATABRICKS_CATALOG"], contract
        refs = set(re.findall(r"\$\{(\w+)\}", yaml.safe_dump(server)))
        assert refs and refs <= set(job["env"]), f"{contract}: {sorted(refs - set(job['env']))}"


DRIFT =ROOT / ".github" / "workflows" / "drift.yml"


def test_drift_check_is_read_only_and_alerts() -> None:
    # terraform-plan is trusted only for environment drift-check from main (infra/wif.tf, D60)
    workflow = yaml.safe_load(DRIFT.read_text(encoding="utf-8"))
    assert set(workflow[True]) == {"schedule", "workflow_dispatch"}
    jobs = workflow["jobs"]
    job = jobs["terraform-plan"]
    assert job["environment"] == "drift-check"
    assert MAIN_ONLY in job["if"]
    (auth,) = _gcp_auth(job)
    assert auth["with"]["service_account"].startswith("terraform-plan@")
    assert auth["with"]["workload_identity_provider"] == "${{ env.GCP_WIF_PROVIDER }}"
    assert workflow["env"]["GCP_WIF_PROVIDER"] == yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["env"]["GCP_WIF_PROVIDER"]
    for name, j in jobs.items():
        assert PROD_SA not in yaml.safe_dump(j), f"{name}: the drift check must not use the prod writer"
    # The IAM comparison (D62) runs as the same read-only account, in the same environment
    iam = jobs["iam-bindings"]
    assert iam["environment"] == "drift-check" and MAIN_ONLY in iam["if"]
    (auth,) = _gcp_auth(iam)
    assert auth["with"]["service_account"].startswith("terraform-plan@")
    assert "apply" not in yaml.safe_dump(iam)
    # So does the key age check (D63)
    keys = jobs["sa-keys"]
    assert keys["environment"] == "drift-check" and MAIN_ONLY in keys["if"]
    (auth,) = _gcp_auth(keys)
    assert auth["with"]["service_account"].startswith("terraform-plan@")
    plan = next(s["run"] for s in job["steps"] if s.get("name") == "terraform plan")
    # Read-only run: no state lock, drift (exit code 2) fails the job, nothing applied
    assert "-lock=false" in plan and "-detailed-exitcode" in plan and 'exit "$code"' in plan
    assert "apply" not in yaml.safe_dump(job)
    assert set(jobs["notify-failure"]["needs"]) == set(jobs) - {"notify-failure"}
    # The watchdog of the weekly dispatch reads GitHub only: no GCP, no environment (D95)
    weekly = jobs["weekly-runs"]
    assert MAIN_ONLY in weekly["if"] and "environment" not in weekly and not _gcp_auth(weekly)
    assert weekly["permissions"] == {"contents": "read", "actions": "read"}


def test_schema_email_after_prod_load_without_the_prod_job_holding_smtp() -> None:
    # New source columns in prod raw (D61): own job, keeps the deploy green
    jobs = _jobs()
    ingest = next(s for s in jobs["deploy-prod"]["steps"] if s.get("id") == "ingest")
    assert "$GITHUB_OUTPUT" in ingest["run"]
    for field in ("new_columns", "removed_columns"):
        assert f".{field} // {{}}" in ingest["run"]
        assert jobs["deploy-prod"]["outputs"][field] == f"${{{{ steps.ingest.outputs.{field} }}}}"
    assert "SMTP_CONN" not in _secrets(jobs["deploy-prod"])
    job = jobs["notify-schema"]
    assert job["needs"] == "deploy-prod"
    assert job["if"].startswith("always()")
    assert "new_columns != '{}'" in job["if"] and "removed_columns != '{}'" in job["if"]
    assert "id-token" not in job["permissions"]
    (step,) = [s for s in job["steps"] if s.get("run")]
    # Column names reach the script through env, never inlined into `run`
    assert "${{" not in step["run"]
    assert step["env"]["NEW_COLUMNS"] == "${{ needs.deploy-prod.outputs.new_columns }}"
    assert step["env"]["REMOVED_COLUMNS"] == "${{ needs.deploy-prod.outputs.removed_columns }}"


def _notify_schema(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.syspath_prepend(str(ROOT / ".github" / "scripts"))  # its `from notify_failure import`
    spec = importlib.util.spec_from_file_location("notify_schema", ROOT / ".github" / "scripts" / "notify_schema.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("new_columns", "removed_columns", "subject"),
    [
        ('{"orders": ["order_channel"]}', "{}", "[olist prod] SCHEMA: 1 new source column in orders"),
        ("{}", '{"sellers": ["seller_zip_code_prefix"]}', "[olist prod] SCHEMA: 1 source column removed in sellers"),
        ("{}", "{}", None),
    ],
)
def test_notify_schema_sends_only_for_column_changes(
    monkeypatch: pytest.MonkeyPatch, new_columns: str, removed_columns: str, subject: str | None
) -> None:
    module = _notify_schema(monkeypatch)
    calls: list[str] = []
    monkeypatch.setattr(module, "send", lambda _uri, _to, subject, _html: calls.append(subject))
    for name, value in {
        "NEW_COLUMNS": new_columns,
        "REMOVED_COLUMNS": removed_columns,
        "SMTP_CONN": "smtp://u:p@smtp.example.com:587?disable_ssl=true",
        "ALERT_EMAILS": "a@example.com",
        "GITHUB_REPOSITORY": "o/r",
        "GITHUB_RUN_ID": "1",
    }.items():
        monkeypatch.setenv(name, value)
    module.main()
    assert calls == ([subject] if subject else [])


def test_databricks_skips_when_the_warehouse_is_unavailable() -> None:
    # D78: "can't start compute" ends the run as skipped, without a failure email
    job = _databricks()["jobs"]["dbt-build-databricks"]
    names = [s.get("name") for s in job["steps"]]
    probe = names.index("Wait for the SQL warehouse")
    assert job["steps"][probe]["id"] == "warehouse"
    assert "databricks_warehouse.py" in job["steps"][probe]["run"]
    assert probe < names.index("Ingest raw data (dlt → Databricks)")
    for step in job["steps"][probe + 1:]:
        assert "steps.warehouse.outputs.available == 'true'" in step.get("if", ""), f"runs without a warehouse: {step['name']}"


def test_cleanup_runs_as_the_janitor_from_main_only() -> None:
    # dataset-janitor is trusted only for environment janitor from main (infra/wif.tf, D137)
    workflow = yaml.safe_load((ROOT / ".github" / "workflows" / "cleanup.yml").read_text(encoding="utf-8"))
    assert set(workflow[True]) == {"schedule", "workflow_dispatch"}
    assert workflow[True]["workflow_dispatch"]["inputs"]["apply"]["default"] is False
    assert workflow[True]["workflow_dispatch"]["inputs"]["probe"]["default"] is False
    jobs = workflow["jobs"]
    job = jobs["drop-datasets"]
    assert job["environment"] == "janitor"
    assert MAIN_ONLY in job["if"]
    assert job["permissions"].get("id-token") == "write"
    (auth,) = _gcp_auth(job)
    assert auth["with"]["service_account"].startswith("dataset-janitor@")
    assert auth["with"]["workload_identity_provider"] == "${{ env.GCP_WIF_PROVIDER }}"
    assert "credentials_json" not in auth["with"]
    assert (
        workflow["env"]["GCP_WIF_PROVIDER"]
        == yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["env"]["GCP_WIF_PROVIDER"]
    )
    # Only the cleanup holds the janitor, and it never holds another identity
    text = yaml.safe_dump(job)
    assert PROD_SA not in text and "olist-ci@" not in text and "terraform-plan@" not in text
    assert "dataset-janitor@" not in yaml.safe_dump(_jobs())
    # A manual run drops only when asked; the schedule always drops
    run = next(s for s in job["steps"] if s.get("name") == "List and drop")
    assert run["env"]["APPLY"] == "${{ github.event_name == 'schedule' || inputs.apply }}"
    # The probe only runs when asked by hand, and goes first so it never drops anything
    assert run["env"]["PROBE"] == "${{ inputs.probe }}"
    assert run["run"].index("--probe-refusal") < run["run"].index("--apply")
    assert set(jobs["notify-failure"]["needs"]) == set(jobs) - {"notify-failure"}


def test_ingest_steps_have_a_step_timeout() -> None:
    """A hung feed call (issue #399) must fail the ingest step in minutes, not at the job limit."""
    jobs = _jobs()
    for job, prefix in (("dbt-build", "Ingest raw data (dlt"), ("deploy-prod", "Ingest raw data (dlt")):
        steps = [s for s in jobs[job]["steps"] if str(s.get("name", "")).startswith(prefix)]
        assert steps, f"{job}: no ingest step found"
        for step in steps:
            limit = step.get("timeout-minutes")
            assert limit and limit < jobs[job]["timeout-minutes"], f"{job}: {step['name']} needs a step timeout"


def test_prod_manifest_comes_only_from_a_run_of_this_repository() -> None:
    """#461: a fork PR from a branch named main can upload an artifact of the same name."""
    text = (ROOT / ".github" / "workflows" / "ci-cd.yml").read_text(encoding="utf-8")
    filters = [line for line in text.splitlines() if '.workflow_run.head_branch == "main"' in line]
    assert len(filters) == 3
    assert all(".workflow_run.head_repository_id == .workflow_run.repository_id" in line for line in filters)
