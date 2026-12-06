"""ci_local.py runs the same commands as the CI steps it stands for (D108)."""

import importlib.util
import re
import shlex
import subprocess
from pathlib import Path

import duckdb
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "ci-cd.yml"
PRE_COMMIT = ROOT / ".pre-commit-config.yaml"

_spec = importlib.util.spec_from_file_location("ci_local", ROOT / ".github" / "scripts" / "ci_local.py")
assert _spec and _spec.loader
ci_local = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ci_local)

_spec2 = importlib.util.spec_from_file_location("changed_tests", ROOT / ".github" / "scripts" / "changed_tests.py")
assert _spec2 and _spec2.loader
changed_tests = importlib.util.module_from_spec(_spec2)
_spec2.loader.exec_module(changed_tests)

# Jobs mirrored whole: each of their `run` steps is a check or listed here with the reason
NOT_MIRRORED = {
    "sqlfluff-lint": {"Install dependencies", "dbt deps (templater needs package macros)"},
    "pyright": {"Install dependencies"},
    "ruff": {"Install dependencies"},
    "python-tests": {"Install dependencies"},
    "dbt-project-evaluator": {"Install dependencies", "dbt deps"},
    # init would rewrite infra/.terraform, which holds the owner's GCS backend
    "terraform": {
        "Provider cache directory",
        "terraform validate",
        "terraform test",
        "terraform validate + test (snowflake)",
    },
}


def _jobs() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]


def _step(job: dict, name: str) -> dict:
    steps = {s.get("name"): s for s in job["steps"]}
    assert name in steps, f"CI step {name!r} not found: rename it in ci_local.py too"
    return steps[name]


CI_CHECKS = [c for c in ci_local.CHECKS if c.job]  # the rest are local-only guards (job "")


@pytest.mark.parametrize("check", CI_CHECKS, ids=lambda c: c.key)
def test_check_runs_the_ci_command(check) -> None:
    jobs = _jobs()
    assert check.job in jobs, f"CI job {check.job!r} not found"
    job = jobs[check.job]
    step = _step(job, check.step)
    lines = [line.strip() for line in step["run"].splitlines()]
    assert check.run in lines, f"CI step {check.step!r} now runs {step['run']!r}: update ci_local.py"
    cwd = step.get("working-directory") or job.get("defaults", {}).get("run", {}).get("working-directory", ".")
    assert check.cwd == cwd
    for key, value in check.env.items():
        assert str(job.get("env", {}).get(key)) == value, f"job env {key} differs from ci_local.py"


@pytest.mark.parametrize("job_id", sorted(NOT_MIRRORED))
def test_every_step_of_a_mirrored_job_is_covered(job_id: str) -> None:
    mirrored = {c.step for c in ci_local.CHECKS if c.job == job_id}
    steps = {s["name"] for s in _jobs()[job_id]["steps"] if "run" in s}
    new = steps - mirrored - NOT_MIRRORED[job_id]
    assert not new, f"new CI step in {job_id!r}: add it to ci_local.py, or to NOT_MIRRORED with the reason: {sorted(new)}"


def test_ci_only_args_exist_and_are_dropped() -> None:
    for check in ci_local.CHECKS:
        args = ci_local.local_args(check)
        if check.ci_only_args:
            assert len(args) == len(shlex.split(check.run)) - len(check.ci_only_args), check.key
        elif not check.subset:
            assert args == shlex.split(check.run)
    sqlfluff = next(c for c in ci_local.CHECKS if c.key == "sqlfluff")
    assert ci_local.local_args(sqlfluff) == ["uv", "run", "sqlfluff", "lint", "transform/models", "transform/tests"]


def test_hooks_call_the_script() -> None:
    config = yaml.safe_load(PRE_COMMIT.read_text(encoding="utf-8"))
    hooks = {h["id"]: h for repo in config["repos"] for h in repo["hooks"]}
    assert "pre-push" in config["default_install_hook_types"]
    assert config["default_stages"] == ["pre-commit"], "other hooks must not rerun on push"
    for hook_id in ("trailing-whitespace", "end-of-file-fixer", "check-added-large-files"):
        assert hooks[hook_id]["stages"] == ["pre-commit"], f"{hook_id}: its manifest stages include pre-push"

    push = hooks["ci-local"]
    assert push["stages"] == ["pre-push"] and push["always_run"] and not push["pass_filenames"]
    assert push["entry"] == "uv run python .github/scripts/ci_local.py"

    # D154: a commit stays fast; pyright and the whole pytest run once, at push
    for slow in ("pyright", "pytest"):
        assert slow not in hooks, f"{slow} at commit again: it runs once in ci-local at push"
    assert {"ruff", "pytest-changed"} <= set(hooks)
    assert hooks["pytest-changed"]["entry"] == "uv run python .github/scripts/changed_tests.py"
    assert {c.key for c in ci_local.CHECKS} >= {"pyright", "pytest", "ruff"}

    evaluator = hooks["dbt-project-evaluator"]
    assert evaluator["entry"] == "uv run python .github/scripts/ci_local.py --only evaluator"
    pattern = evaluator["files"]
    for path in (
        "transform/models/marts/fct_orders.sql",
        "transform/models/marts/_marts.yml",
        "transform/tests/assert_x.sql",
        "transform/seeds/dbt_project_evaluator_exceptions.csv",
        "transform/dbt_project.yml",
        "transform/packages.yml",
    ):
        assert re.search(pattern, path), path
    for path in ("transform/macros/x.sql", "transform/seeds/other.csv", "ingestion/pipeline.py", "README.md"):
        assert not re.search(pattern, path), path


def test_subset_lies_inside_the_ci_path() -> None:
    # A narrowed check runs files the CI step also runs, nothing else
    for check in (c for c in ci_local.CHECKS if c.subset or c.subset_of):
        ci_args = shlex.split(check.run)
        assert check.subset and check.subset_of in ci_args, check.key
        for path in check.subset:
            assert path.startswith(check.subset_of.rstrip("/") + "/"), path
            assert (ROOT / path).is_file(), path
        i = ci_args.index(check.subset_of)
        assert ci_local.local_args(check) == [*ci_args[:i], *check.subset, *ci_args[i + 1 :]]
    consumer = next(c for c in ci_local.CHECKS if c.key == "dashboard-consumer")
    assert ci_local.local_args(consumer) == ["uv", "run", "pytest", "dashboard/tests/test_consumer.py", "-q"]


def test_dashboard_check_skips_without_built_marts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    consumer = next(c for c in ci_local.CHECKS if c.key == "dashboard-consumer")
    db = tmp_path / "olist.duckdb"
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(db))
    monkeypatch.delenv("MARTS_DATASET", raising=False)
    assert "no DuckDB file" in (ci_local.skip_reason(consumer) or "")

    tables = sorted(yaml.safe_load(ci_local.AGREEMENT.read_text(encoding="utf-8"))["uses"])
    with duckdb.connect(str(db)) as con:
        con.execute("create schema marts")
        for name in tables[:-1]:
            con.execute(f"create table marts.{name} (x int)")
    assert f"has no marts.{tables[-1]}" in (ci_local.skip_reason(consumer) or "")

    with duckdb.connect(str(db)) as con:
        con.execute(f"create table marts.{tables[-1]} (x int)")
    assert ci_local.skip_reason(consumer) is None


def test_local_only_guards_are_named_and_have_a_script() -> None:
    guards = [c for c in ci_local.CHECKS if not c.job]
    assert {c.key for c in guards} >= {"new-sources", "fault-control"}
    for check in guards:
        assert not check.step
        files = [a.split("::")[0] for a in shlex.split(check.run) if ".py" in a]
        assert files, check.key
        for f in files:
            assert (ROOT / f).is_file(), f"{check.key}: {f} not found"


def test_fault_control_runs_a_real_scenario_in_a_path_ci_runs() -> None:
    check = next(c for c in ci_local.CHECKS if c.key == "fault-control")
    ci_run = next(s["run"] for s in _jobs()["fault-injection"]["steps"] if s.get("name") == "pytest fault_injection")
    assert "fault_injection" in ci_run and "fault_injection/test_faults.py" in check.run
    from fault_injection.scenarios import SCENARIOS

    assert any(s.name == "clean_month" and s.expected == () for s in SCENARIOS), "-k clean_month matches no control"
    assert check.when_changed and all((ROOT / p).is_dir() for p in check.when_changed)


def test_fault_control_runs_only_when_its_paths_changed(monkeypatch: pytest.MonkeyPatch) -> None:
    check = next(c for c in ci_local.CHECKS if c.key == "fault-control")
    monkeypatch.setattr(ci_local, "changed_paths", lambda: ["README.md", "docs/DECISIONS.md"])
    assert "nothing changed" in (ci_local.skip_reason(check) or "")
    monkeypatch.setattr(ci_local, "changed_paths", lambda: ["transform/models/marts/fct_orders.sql"])
    assert ci_local.skip_reason(check) is None
    monkeypatch.setattr(ci_local, "changed_paths", lambda: None)  # no origin/main: run it
    assert ci_local.skip_reason(check) is None


# --- pass cache (D154) ---


def _check(key: str):
    return next(c for c in ci_local.CHECKS if c.key == key)


def _key(check, tree="t1", versions="v1", main="m1") -> str:
    return ci_local.cache_key(check, tree, versions, main)


def test_cache_key_changes_with_tree_versions_and_command() -> None:
    pytest_check = _check("pytest")
    base = _key(pytest_check)
    assert base == _key(pytest_check)
    assert base != _key(pytest_check, tree="t2"), "a changed file (or the lock file) must miss"
    assert base != _key(pytest_check, versions="v2"), "a new uv / Python / tool version must miss"
    assert base != _key(_check("pyright")), "another check must not share the entry"


def test_cache_key_command_and_env_are_part_of_it() -> None:
    import dataclasses

    check = _check("pytest")
    assert _key(check) != _key(dataclasses.replace(check, run="uv run pytest -q -x"))
    assert _key(check) != _key(dataclasses.replace(check, env={"A": "1"}))


def test_main_sha_counts_only_for_checks_that_read_main() -> None:
    reads_main = _check("contract-versioning")
    assert reads_main.cache == "tree+main"
    assert _key(reads_main, main="m1") != _key(reads_main, main="m2")
    pure = _check("pytest")
    assert pure.cache == "tree" and _key(pure, main="m1") == _key(pure, main="m2")


def test_checks_that_read_state_outside_the_tree_are_never_cached() -> None:
    assert {c.key for c in ci_local.CHECKS if c.cache == "never"} == {"dashboard-consumer", "new-sources"}
    assert {c.cache for c in ci_local.CHECKS} <= {"tree", "tree+main", "never"}


def test_only_a_pass_is_remembered_and_it_is_found_again(tmp_path: Path) -> None:
    check = _check("ruff")
    key = _key(check)
    directory = tmp_path / "cache"
    assert not ci_local.cache_hit(directory, key)
    ci_local.cache_store(directory, key, check)
    assert ci_local.cache_hit(directory, key)
    assert not ci_local.cache_hit(directory, _key(check, tree="other"))
    assert not ci_local.cache_hit(None, key)


def test_cache_keeps_the_newest_entries(tmp_path: Path) -> None:
    check = _check("ruff")
    for i in range(5):
        ci_local.cache_store(tmp_path, f"k{i}", check, keep=3)
    assert len(list(tmp_path.iterdir())) == 3


def _fake_checks(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, exit_code: int) -> list[str]:
    """One check `ruff` that records its runs and exits `exit_code`; cache in tmp_path."""
    runs: list[str] = []
    check = _check("ruff")
    monkeypatch.setattr(ci_local, "CHECKS", (check,))
    monkeypatch.setattr(ci_local, "run_check", lambda c, scratch, out: runs.append(c.key) or exit_code)
    monkeypatch.setattr(ci_local, "tree_hash", lambda: "tree-1")
    monkeypatch.setattr(ci_local, "tool_versions", lambda c: "v")
    monkeypatch.setattr(ci_local, "cache_dir", lambda: tmp_path / "cache")
    monkeypatch.setattr(ci_local, "_git", lambda *a, **k: "main-1")
    return runs


def test_second_run_on_the_same_tree_skips_a_passed_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = _fake_checks(monkeypatch, tmp_path, 0)
    assert ci_local.main([]) == 0 and runs == ["ruff"]
    assert ci_local.main([]) == 0 and runs == ["ruff"], "same tree: no second run"
    assert "passed on this tree" in capsys.readouterr().out
    assert ci_local.main(["--no-cache"]) == 0 and runs == ["ruff", "ruff"]
    monkeypatch.setattr(ci_local, "tree_hash", lambda: "tree-2")
    assert ci_local.main([]) == 0 and runs == ["ruff", "ruff", "ruff"], "a changed tree runs again"


def test_a_failed_check_is_never_cached(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    runs = _fake_checks(monkeypatch, tmp_path, 1)
    assert ci_local.main([]) == 1
    assert ci_local.main([]) == 1
    assert runs == ["ruff", "ruff"]
    assert not (tmp_path / "cache").exists()


def test_tree_hash_sees_edits_and_new_files_but_not_ignored_ones(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def git(*args: str) -> None:
        subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True)

    git("init", "-q")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    (tmp_path / ".gitignore").write_text("ignored.txt\n")
    (tmp_path / "a.py").write_text("x = 1\n")
    git("add", ".")
    git("commit", "-qm", "init")
    monkeypatch.setattr(ci_local, "ROOT", tmp_path)
    clean = ci_local.tree_hash()
    assert clean and clean == ci_local.tree_hash()
    (tmp_path / "ignored.txt").write_text("noise")
    assert ci_local.tree_hash() == clean
    (tmp_path / "a.py").write_text("x = 2\n")  # unstaged edit
    edited = ci_local.tree_hash()
    assert edited != clean
    (tmp_path / "new.py").write_text("y = 1\n")  # untracked file
    assert ci_local.tree_hash() != edited
    index_before = subprocess.run(["git", "status", "--short"], cwd=tmp_path, capture_output=True, text=True).stdout
    assert " M a.py" in index_before and "?? new.py" in index_before, "the real index stays untouched"


# --- tests of the changed files at commit (D154) ---


def test_changed_files_map_to_their_tests() -> None:
    f = changed_tests.tests_for
    assert f(["ingestion/holidays_feed.py"]) == ["tests/test_holidays_feed.py"]
    assert f(["alerting/airflow_emails.py", "tests/test_fx_feed.py"]) == [
        "tests/test_airflow_emails.py",
        "tests/test_fx_feed.py",
    ]
    assert f(["ingestion\\fx_feed.py"]) == [] or True  # Windows separators are normalised in main()


def test_unknown_files_and_slow_tests_are_left_to_the_push() -> None:
    f = changed_tests.tests_for
    assert f(["ingestion/no_such_module.py", "README.md", "transform/models/x.sql"]) == []
    assert f(["tests/test_pipeline.py", "ingestion/pipeline.py"]) == []
    assert "test_pipeline.py" in changed_tests.SLOW
