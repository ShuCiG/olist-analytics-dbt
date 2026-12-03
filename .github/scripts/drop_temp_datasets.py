"""Drop throwaway BigQuery datasets: drills, scale tests, leftover CI datasets (#343, D137).

Dry run by default; `--apply` drops. A dataset is dropped only if it passes three guards:
- its name matches one of RULES (dr254_raw, scale10x_marts, ci_pr_12_34_marts) and no
  protected pattern (the layers, airflow_*, elementary),
- it is older than the rule's minimum age (BigQuery refuses to drop a dataset in its first
  7 days after creation, so drills and scale tests wait 8; a CI dataset has 1 day: CI drops
  it itself, so one left behind is a failed cleanup),
- it carries no label `keep`.
GCP checks the name again (janitor.tf): the account can't delete a dataset outside the
prefixes dr*, scale*, ci_pr_*, whatever this script asks for.

`--probe-refusal` checks that refusal live (D137): it deletes a name inside the prefixes that
does not exist (the IAM condition lets the call through: 404) and an empty dataset outside
them (the condition denies it: 403, the dataset survives). BigQuery answers 404 for a missing
dataset before it looks at IAM, so the outside probe must be a real, empty dataset.

Usage: python .github/scripts/drop_temp_datasets.py [--apply | --probe-refusal] [--project ID]
Env:   Application Default Credentials (google-github-actions/auth in CI)
       GITHUB_STEP_SUMMARY  the report is appended to it when set
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

PROJECT = "olist-analytics-dbt-472315"

# (name pattern, minimum age in days)
RULES: list[tuple[re.Pattern[str], int]] = [
    (re.compile(r"^dr\d+[a-z]*_[a-z0-9_]+$"), 8),  # disaster recovery drills (dr254_raw, dr254b_marts)
    (re.compile(r"^scale\d+x[a-z0-9_]*$"), 8),  # scale tests (#250)
    (re.compile(r"^ci_pr_\d+_\d+(_[a-z0-9_]+)?$"), 1),  # PR CI datasets a failed cleanup left behind
]

# Never dropped, even if a rule matched: the long-lived datasets (infra/datasets.tf)
PROTECTED = re.compile(r"^(airflow_)?(raw|raw_staging|staging|intermediate|marts|seeds|snapshots|elementary)$")

KEEP_LABEL = "keep"


@dataclass
class DatasetInfo:
    dataset_id: str
    created: datetime
    labels: dict[str, str] = field(default_factory=dict)


@dataclass
class Plan:
    drop: list[DatasetInfo] = field(default_factory=list)
    keep: list[tuple[DatasetInfo, str]] = field(default_factory=list)  # (dataset, why)


def min_age_days(name: str) -> int | None:
    """The rule's minimum age for a name, or None when no rule covers it."""
    if PROTECTED.match(name):
        return None
    for pattern, days in RULES:
        if pattern.match(name):
            return days
    return None


def plan(datasets: list[DatasetInfo], now: datetime) -> Plan:
    out = Plan()
    for ds in sorted(datasets, key=lambda d: d.dataset_id):
        days = min_age_days(ds.dataset_id)
        if days is None:
            # Datasets no rule covers are not reported one by one: they are most of the project
            continue
        age = now - ds.created
        if KEEP_LABEL in ds.labels:
            out.keep.append((ds, f"label {KEEP_LABEL}"))
        elif age < timedelta(days=days):
            out.keep.append((ds, f"{age.days} d old, drops after {days} d"))
        else:
            out.drop.append(ds)
    return out


def report(p: Plan, apply: bool, failed: dict[str, str], now: datetime) -> str:
    lines = [f"## Throwaway BigQuery datasets ({'apply' if apply else 'dry run'}, {now:%Y-%m-%d %H:%M} UTC)", ""]
    verb = "Dropped" if apply else "Would drop"
    lines.append(f"{verb}: {len(p.drop) - len(failed) if apply else len(p.drop)}")
    for ds in p.drop:
        status = f" FAILED: {failed[ds.dataset_id]}" if ds.dataset_id in failed else ""
        lines.append(f"- `{ds.dataset_id}` (created {ds.created:%Y-%m-%d %H:%M} UTC){status}")
    lines.append(f"\nKept: {len(p.keep)}")
    for ds, why in p.keep:
        lines.append(f"- `{ds.dataset_id}`: {why}")
    return "\n".join(lines) + "\n"


def list_datasets(project: str) -> list[DatasetInfo]:
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    out: list[DatasetInfo] = []
    for item in client.list_datasets():
        if min_age_days(item.dataset_id) is None:
            continue  # no table or label call for the datasets that are not candidates
        ds = client.get_dataset(item.reference)
        assert ds.created is not None
        out.append(DatasetInfo(ds.dataset_id, ds.created, dict(ds.labels or {})))
    return out


def drop(project: str, p: Plan) -> dict[str, str]:
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    failed: dict[str, str] = {}
    for ds in p.drop:
        try:
            client.delete_dataset(f"{project}.{ds.dataset_id}", delete_contents=True, not_found_ok=True)
        except Exception as exc:  # report every dataset, fail at the end
            failed[ds.dataset_id] = str(exc).splitlines()[0][:200]
    return failed


PROBE_INSIDE = "dr0probe_refusal"  # matches the prefix dr*, never exists: IAM lets the call through (404)
PROBE_OUTSIDE = "zz_probe_refusal"  # no prefix of janitor.tf, an empty dataset the owner keeps: IAM must deny (403)


def probe_verdict(inside: int, outside: int) -> tuple[bool, str]:
    """HTTP codes of the delete calls on the two probe names -> (refusal proven, text)."""
    if outside == 404:
        return False, (
            f"INCONCLUSIVE: `{PROBE_OUTSIDE}` does not exist, and BigQuery answers 404 before it checks IAM. "
            f"Create it empty: bq mk --dataset --location=EU {PROJECT}:{PROBE_OUTSIDE}"
        )
    if outside != 403:
        return False, f"FAIL: the dataset outside the prefixes got {outside}, not 403: the IAM condition does not refuse it"
    if inside != 404:
        return False, f"FAIL: inside the prefixes got {inside}, not 404: 403 outside proves nothing (the account may lack the permission everywhere)"
    return True, "OK: the existing dataset outside the prefixes was refused by IAM (403), the name inside got through to 'not found' (404)"


def probe_code(project: str, name: str) -> int:
    from google.api_core import exceptions
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    try:
        client.delete_dataset(f"{project}.{name}", delete_contents=False, not_found_ok=False)
    except exceptions.GoogleAPICallError as exc:
        return int(exc.code or 0)
    return 200  # the dataset existed and is gone: not a probe name any more


def probe_refusal(project: str) -> bool:
    inside = probe_code(project, PROBE_INSIDE)
    outside = probe_code(project, PROBE_OUTSIDE)
    ok, text = probe_verdict(inside, outside)
    lines = [
        "## Janitor refusal probe",
        "",
        f"- `{PROBE_INSIDE}` (inside dr*): {inside}",
        f"- `{PROBE_OUTSIDE}` (outside): {outside}",
        "",
        text,
    ]
    text = "\n".join(lines) + "\n"
    print(text)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a", encoding="utf-8") as f:
            f.write(text)
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="drop (default: list only)")
    parser.add_argument("--probe-refusal", action="store_true", help="check the IAM refusal on a name outside the prefixes")
    parser.add_argument("--project", default=PROJECT)
    args = parser.parse_args()

    if args.probe_refusal:
        sys.exit(0 if probe_refusal(args.project) else 1)

    now = datetime.now(UTC)
    p = plan(list_datasets(args.project), now)
    failed = drop(args.project, p) if args.apply else {}
    text = report(p, args.apply, failed, now)
    print(text)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a", encoding="utf-8") as f:
            f.write(text)
    if failed:
        print(f"::error::{len(failed)} dataset(s) could not be dropped")
        sys.exit(1)


if __name__ == "__main__":
    main()
