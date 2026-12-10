""".github/scripts/mask_emails.py (#482): personal addresses masked in the public drift output."""

import importlib.util
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("mask_emails", ROOT / ".github" / "scripts" / "mask_emails.py")
assert _spec and _spec.loader
mask_emails = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mask_emails)

PLAN = """\
  # google_project_iam_member.extra["user:jane.doe@gmail.com"] will be destroyed
  - resource "google_project_iam_member" "extra" {
      - member  = "user:jane.doe@gmail.com" -> null
      - members = ["group:data-team@example.org", "serviceAccount:dbt-runner@p-1.iam.gserviceaccount.com"]
      - email_address = "alerts@example.com"
    }
Plan: 0 to add, 0 to change, 1 to destroy.
"""


def test_personal_addresses_are_masked() -> None:
    out = mask_emails.mask(PLAN)
    for address in ("jane.doe@gmail.com", "data-team@example.org", "alerts@example.com"):
        assert address not in out
    assert 'extra["user:j***@gmail.com"]' in out and '"group:d***@example.org"' in out and '"a***@example.com"' in out


def test_service_accounts_and_the_rest_stay() -> None:
    out = mask_emails.mask(PLAN)
    assert "serviceAccount:dbt-runner@p-1.iam.gserviceaccount.com" in out
    assert out.count("\n") == PLAN.count("\n") and "Plan: 0 to add, 0 to change, 1 to destroy." in out


def test_every_plan_output_of_the_drift_job_is_masked() -> None:
    job = yaml.safe_load((ROOT / ".github" / "workflows" / "drift.yml").read_text(encoding="utf-8"))["jobs"]
    (step,) = [s for j in job.values() for s in j.get("steps", []) if s.get("name") == "terraform plan"]
    lines = [line.strip() for line in step["run"].splitlines()]
    printing = [line for line in lines if "plan.txt" in line and "terraform plan" not in line] + [
        line for line in lines if line.startswith("terraform show")
    ]
    assert len(printing) == 3
    assert all("mask_emails.py" in line for line in printing), printing
