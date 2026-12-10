""".github/scripts/failed_deploys.py (#462): failed prod deploys since the baseline, no GitHub calls."""

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("failed_deploys", ROOT / ".github" / "scripts" / "failed_deploys.py")
assert _spec and _spec.loader
failed_deploys = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(failed_deploys)

REPO_ID = 7
BASELINE = 100
CURRENT = 200


def run(
    run_id: int, *, event: str = "push", branch: str = "main", repo_id: int = REPO_ID, status: str = "completed"
) -> dict:
    return {"id": run_id, "event": event, "head_branch": branch, "head_repository": {"id": repo_id}, "status": status}


def deploy(conclusion: str | None) -> list[dict]:
    return [
        {"name": "dbt build (DuckDB)", "conclusion": "success"},
        {"name": failed_deploys.DEPLOY_JOB, "conclusion": conclusion},
    ]


def fake_api(runs: list[dict], jobs: dict[int, list[dict]]):
    def get(path: str) -> dict:
        if path == "repos/o/r":
            return {"id": REPO_ID}
        if "/workflows/" in path:
            return {"workflow_runs": runs}
        run_id = int(path.split("/runs/")[1].split("/")[0])
        return {"jobs": jobs[run_id]}

    return get


def test_no_run_since_the_baseline() -> None:
    get = fake_api([run(CURRENT), run(BASELINE), run(90)], {})
    assert failed_deploys.failed_since(get, "o/r", BASELINE, CURRENT) == []


def test_failed_deploy_after_the_baseline_is_named() -> None:
    runs = [run(CURRENT), run(150), run(120), run(BASELINE)]
    jobs = {150: deploy("failure"), 120: deploy("skipped")}
    assert failed_deploys.failed_since(fake_api(runs, jobs), "o/r", BASELINE, CURRENT) == [150]


@pytest.mark.parametrize("conclusion", ["failure", "cancelled", "timed_out"])
def test_every_unfinished_deploy_counts(conclusion: str) -> None:
    assert failed_deploys.deploy_failed(deploy(conclusion))


@pytest.mark.parametrize("conclusion", ["success", "skipped", None])
def test_skipped_or_successful_deploy_loaded_nothing_missed(conclusion: str | None) -> None:
    assert not failed_deploys.deploy_failed(deploy(conclusion))


def test_run_without_a_deploy_job_does_not_count() -> None:
    assert not failed_deploys.deploy_failed([{"name": "lint", "conclusion": "failure"}])


def test_only_this_repositorys_completed_main_runs() -> None:
    runs = [
        run(CURRENT),
        run(190, event="pull_request"),  # a PR whose branch is called main
        run(180, repo_id=99),  # a fork's run
        run(170, status="in_progress"),
        run(160, branch="feat/x"),
        run(150, event="workflow_dispatch"),
        run(BASELINE),
    ]
    assert failed_deploys.runs_since(runs, BASELINE, CURRENT, REPO_ID) == [150]


def test_full_page_that_does_not_reach_the_baseline_raises() -> None:
    runs = [run(BASELINE + 1 + i) for i in range(failed_deploys.PER_PAGE)]
    with pytest.raises(failed_deploys.IncompleteListError):
        failed_deploys.runs_since(runs, BASELINE, CURRENT, REPO_ID)
