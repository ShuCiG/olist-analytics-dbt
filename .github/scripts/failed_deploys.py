"""Prod deploys on main since the baseline run that started and did not succeed (#462).

`deploy-prod` loads raw rows before it builds. When the build fails, no
`prod-manifest` is uploaded, and the next run's load finds nothing new: a slim build
against the older baseline would never build the rows the failed run loaded. The
Build scope step runs in full when this prints a run id.

Prints the ids of main runs (push or manual, this repository) newer than the baseline
run whose job `Deploy to BigQuery prod` ended failed, cancelled or timed out, one line.
A run whose deploy was skipped (no code change, an earlier job failed) loaded nothing.
Exits 1 when the runs since the baseline cannot all be seen (the caller then builds
in full).

Usage: python .github/scripts/failed_deploys.py <baseline run id>
Env:   GH_TOKEN, GITHUB_REPOSITORY, GITHUB_RUN_ID (set in Actions); standard library only
"""

from __future__ import annotations

import json
import os
import sys
import urllib.request
from collections.abc import Callable

DEPLOY_JOB = "Deploy to BigQuery prod"
NOT_SUCCEEDED = {"failure", "cancelled", "timed_out"}
MAIN_EVENTS = {"push", "workflow_dispatch"}
PER_PAGE = 100


class IncompleteListError(Exception):
    """The listed page does not reach back to the baseline run."""


def runs_since(runs: list[dict], baseline: int, current: int, repo_id: int) -> list[int]:
    """Ids of this repository's completed main runs after the baseline, oldest first.

    Raises IncompleteListError when the page may miss runs: the page is full and its
    oldest run is still newer than the baseline.
    """
    if runs and len(runs) >= PER_PAGE and min(r["id"] for r in runs) > baseline:
        raise IncompleteListError(f"{len(runs)} runs listed, none at or before run {baseline}")
    return sorted(
        r["id"]
        for r in runs
        if r["id"] > baseline
        and r["id"] != current
        and r.get("status") == "completed"
        and r.get("event") in MAIN_EVENTS
        and r.get("head_branch") == "main"
        and (r.get("head_repository") or {}).get("id") == repo_id
    )


def deploy_failed(jobs: list[dict]) -> bool:
    """True when the run's deploy job started and did not succeed."""
    return any(j.get("name") == DEPLOY_JOB and j.get("conclusion") in NOT_SUCCEEDED for j in jobs)


def failed_since(get: Callable[[str], dict], repo: str, baseline: int, current: int) -> list[int]:
    repo_id = get(f"repos/{repo}")["id"]
    runs = get(f"repos/{repo}/actions/workflows/ci-cd.yml/runs?branch=main&per_page={PER_PAGE}")["workflow_runs"]
    return [
        run_id
        for run_id in runs_since(runs, baseline, current, repo_id)
        if deploy_failed(get(f"repos/{repo}/actions/runs/{run_id}/jobs?per_page=100")["jobs"])
    ]


def gh_get(path: str) -> dict:
    req = urllib.request.Request(
        f"https://api.github.com/{path}",
        headers={
            "Authorization": f"Bearer {os.environ['GH_TOKEN']}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def main() -> int:
    baseline = int(sys.argv[1])
    failed = failed_since(gh_get, os.environ["GITHUB_REPOSITORY"], baseline, int(os.environ["GITHUB_RUN_ID"]))
    print(" ".join(str(i) for i in failed))
    return 0


if __name__ == "__main__":
    sys.exit(main())
