"""Run the CI checks that need no cloud, locally, before a push (D108).

Each check is a step of `.github/workflows/ci-cd.yml`, kept here with the command
exactly as CI writes it; `tests/test_ci_local.py` fails when the two drift apart.
Checks run in parallel lanes; the first failure stops the lanes from starting
anything new, and its output is printed with the CI job it stands for.

    uv run python .github/scripts/ci_local.py               # all checks (pre-push hook)
    uv run python .github/scripts/ci_local.py --only evaluator
    uv run python .github/scripts/ci_local.py --list
    uv run python .github/scripts/ci_local.py --no-cache    # run everything, ignore earlier passes

A check that passed is remembered by a key: its command, a hash of the whole working tree
(tracked and untracked files, `.gitignore` respected), the uv and Python versions and, for a check
that needs an outside binary, that binary's version. The same key later prints "passed on this tree"
and skips the run; a changed file, lock file or tool version is a new key. A failed or skipped
check is never remembered (D154).

The dashboard's consumer-agreement test runs on the marts already built in the
local DuckDB file (skipped, loudly, when there are none); the rest of the dashboard
suite (MetricFlow KPI checks, ~5 min) stays CI-only.

Local-only guards (no CI step): `new-sources` (a source table new on the branch must exist in prod
raw, #353) and `fault-control` (the clean month of the fault injection suite, ~6 min, only when
transform/, ingestion/ or fault_injection/ changed).

Not mirrored (CI only): the dbt builds on DuckDB, BigQuery and Databricks (fresh
ingest, cloud credentials), the other fault injection scenarios (~14-20 min), the Airflow image, the
MCP server tests, and `terraform validate` / `terraform test` (init would rewrite
infra/.terraform, which holds the owner's GCS backend).
"""

import argparse
import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Check:
    key: str
    job: str  # job id in ci-cd.yml
    step: str  # step name in that job
    run: str  # one line of the step's `run`, exactly as in ci-cd.yml
    # Checks in one lane run one after another, lanes in parallel. Lane "dbt" = the
    # checks that write transform/target (sqlfluff's dbt templater, `dbt parse`)
    lane: str
    cwd: str = "."  # the step's working directory, relative to the repo root
    ci_only_args: tuple[str, ...] = ()  # dropped locally (CI output format)
    tool: str = ""  # binary that may be missing locally: the check is then skipped, loudly
    needs_dbt_packages: bool = False
    env: dict[str, str] = field(default_factory=dict)  # the job's env, as in ci-cd.yml
    # Run locally instead of the step's test path (`subset_of`): files inside it
    subset_of: str = ""
    subset: tuple[str, ...] = ()
    needs_marts: bool = False  # reads the marts built in the local DuckDB file
    hint: str = ""  # printed under a failure
    # Runs only when the branch changed a file under one of these paths (vs origin/main)
    when_changed: tuple[str, ...] = ()
    # What a remembered pass depends on besides the tree: "tree", "tree+main" (the check reads
    # origin/main too) or "never" (reads state outside the tree: local marts, prod raw)
    cache: str = "tree"


CHECKS: tuple[Check, ...] = (
    Check(
        "sqlfluff",
        "sqlfluff-lint",
        "sqlfluff lint",
        "uv run sqlfluff lint transform/models transform/tests --format github-annotation-native",
        lane="dbt",
        ci_only_args=("--format", "github-annotation-native"),
        needs_dbt_packages=True,
    ),
    Check(
        "data-product",
        "dbt-build",
        "Data product checks",
        "uv run pytest data-product -q",
        lane="dbt",
        needs_dbt_packages=True,
    ),
    Check("pytest", "python-tests", "pytest", "uv run pytest -q", lane="pytest"),
    Check("pyright", "pyright", "pyright", "uv run pyright", lane="light"),
    Check("ruff", "ruff", "ruff", "uv run ruff check .", lane="light"),
    Check(
        "audit-reports",
        "python-tests",
        "No audit reports in git",
        "uv run python .claude/skills/audit/audit_tools.py check",
        lane="light",
    ),
    Check(
        "contract-versioning",
        "python-tests",
        "Data contract versioning (vs main)",
        "uv run python data-product/check_compatibility.py origin/main",
        lane="light",
        cache="tree+main",
    ),
    Check(
        "api-schema",
        "python-tests",
        "API schema breaking changes (vs main)",
        "uv run python api/check_openapi.py origin/main",
        lane="light",
        cache="tree+main",
    ),
    Check(
        "terraform-fmt",
        "terraform",
        "terraform fmt",
        "terraform fmt -check -recursive -diff",
        lane="light",
        cwd="infra",
        tool="terraform",
    ),
    Check(
        "evaluator",
        "dbt-project-evaluator",
        "dbt build (evaluator models + rule tests)",
        "uv run dbt build --select package:dbt_project_evaluator dbt_project_evaluator_exceptions",
        lane="evaluator",  # own target dir, see run_check
        cwd="transform",
        needs_dbt_packages=True,
        env={"DBT_PROJECT_EVALUATOR": "true"},
    ),
    Check(
        "dashboard-consumer",
        "dbt-build",
        "Dashboard tests",
        "uv run pytest dashboard -q",
        lane="dashboard",  # read-only on the DuckDB file, nothing else here writes it
        subset_of="dashboard",
        subset=("dashboard/tests/test_consumer.py",),
        needs_marts=True,
        cache="never",  # reads the marts in the local DuckDB file, which is not in the tree
        hint=(
            "It runs on the marts in your local DuckDB file. If a model changed on this branch,\n"
            "rebuild them first (`cd transform && uv run dbt build -s marts`), then push again."
        ),
    ),
    # Local only (job ""): no CI step to mirror. PR CI reads prod `raw`, so a new source
    # table has to be loaded there first (#353)
    Check(
        "new-sources",
        "",
        "",
        "uv run python .github/scripts/check_new_sources.py",
        lane="light",
        cache="never",  # reads prod raw: the owner's load can change the answer without a commit
        hint="Only the owner's load into prod raw (command above) fixes it.",
    ),
    # Local only, a slice of CI job `fault injection` (D100, ~14 min whole): the clean
    # control month through loader + dbt. A test that holds on the full dump only (a
    # `relationships` on few customer states, #353) turns it red, as it does in CI
    Check(
        "fault-control",
        "",
        "",
        "uv run pytest fault_injection/test_faults.py -q -k clean_month",
        lane="faults",
        when_changed=("transform/", "ingestion/", "fault_injection/"),
        cache="tree+main",  # `when_changed` compares with origin/main
        hint="The same scenario fails in CI job `fault injection`: run `uv run pytest fault_injection`.",
    ),
)

AGREEMENT = ROOT / "data-product" / "consumers" / "olist-dashboard.yaml"


def local_args(check: Check) -> list[str]:
    """The CI command without its CI-only arguments, narrowed to `subset` if set."""
    args = shlex.split(check.run)
    if check.subset_of:
        i = args.index(check.subset_of)
        args = [*args[:i], *check.subset, *args[i + 1 :]]
    drop = list(check.ci_only_args)
    for i in range(len(args) - len(drop) + 1):
        if drop and args[i : i + len(drop)] == drop:
            return args[:i] + args[i + len(drop) :]
    return args


def missing_marts() -> str | None:
    """Why the local marts can't serve the dashboard tests, or None when they can."""
    import duckdb
    import yaml

    path = Path(os.environ.get("DBT_DUCKDB_PATH", ROOT / "data" / "olist.duckdb"))
    schema = os.environ.get("MARTS_DATASET", "marts")
    if not path.is_file():
        return f"no DuckDB file at {path}"
    tables = set(yaml.safe_load(AGREEMENT.read_text(encoding="utf-8"))["uses"])
    try:
        with duckdb.connect(str(path), read_only=True) as con:
            rows = con.execute(
                "select table_name from information_schema.tables where table_schema = ?", [schema]
            ).fetchall()
    except duckdb.Error as e:  # locked by a writer, or not a DuckDB file
        return f"{path} can't be opened read-only ({type(e).__name__})"
    if missing := sorted(tables - {r[0] for r in rows}):
        return f"{path} has no {schema}.{', '.join(missing)}"
    return None


def changed_paths() -> list[str] | None:
    """Files this branch changes against origin/main (working tree included), None if unknown."""
    done = subprocess.run(
        ["git", "diff", "--name-only", "origin/main"], cwd=ROOT, capture_output=True, text=True, encoding="utf-8"
    )
    return done.stdout.splitlines() if done.returncode == 0 else None


def _git(*args: str, env: dict[str, str] | None = None) -> str | None:
    done = subprocess.run(
        ["git", *args], cwd=ROOT, capture_output=True, text=True, encoding="utf-8", env=env
    )
    return done.stdout.strip() if done.returncode == 0 else None


def tree_hash() -> str | None:
    """Hash of the working tree: tracked and untracked files, ignored ones left out.

    Built in a throwaway copy of the index (`git add -A`, `git write-tree`), so the real index is
    untouched and unstaged edits count: the checks run on the working tree, not on HEAD.
    """
    index = _git("rev-parse", "--path-format=absolute", "--git-path", "index")
    if not index or not Path(index).is_file():
        return None
    with tempfile.TemporaryDirectory(prefix="ci-local-index-") as tmp:
        copy = Path(tmp) / "index"
        shutil.copyfile(index, copy)  # keeps the stat cache: unchanged files are not rehashed
        env = {**os.environ, "GIT_INDEX_FILE": str(copy)}
        if _git("add", "-A", env=env) is None:
            return None
        return _git("write-tree", env=env)


def tool_versions(check: Check) -> str:
    """uv, Python and (when the check needs one) the outside binary, as a string for the cache key."""
    parts = [sys.version, _version_of([shutil.which("uv") or "uv", "--version"])]
    if check.tool:
        parts.append(_version_of([shutil.which(check.tool) or check.tool, "--version"]))
    return " | ".join(parts)


def _version_of(cmd: list[str]) -> str:
    try:
        done = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30)
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    return done.stdout.strip() if done.returncode == 0 else "unknown"


def cache_key(check: Check, tree: str, versions: str, main_sha: str) -> str:
    """Same key = same command on the same files with the same tools = the same answer."""
    material = {
        "check": check.key,
        "args": local_args(check),
        "cwd": check.cwd,
        "env": check.env,
        "tree": tree,
        "versions": versions,
        "main": main_sha if check.cache == "tree+main" else "",
    }
    return hashlib.sha256(json.dumps(material, sort_keys=True).encode()).hexdigest()


def cache_dir() -> Path | None:
    common = _git("rev-parse", "--path-format=absolute", "--git-common-dir")
    return Path(common) / "ci-local-cache" if common else None


def cache_hit(directory: Path | None, key: str) -> bool:
    return directory is not None and (directory / key).is_file()


def cache_store(directory: Path | None, key: str, check: Check, keep: int = 400) -> None:
    """Remember a pass (call on exit code 0 only); the oldest entries beyond `keep` go."""
    if directory is None:
        return
    directory.mkdir(parents=True, exist_ok=True)
    (directory / key).write_text(json.dumps({"check": check.key, "at": time.time()}), encoding="utf-8")
    entries = sorted(directory.iterdir(), key=lambda p: p.stat().st_mtime, reverse=True)
    for old in entries[keep:]:
        old.unlink(missing_ok=True)


def skip_reason(check: Check) -> str | None:
    if check.when_changed:
        changed = changed_paths()
        if changed is not None and not any(p.startswith(check.when_changed) for p in changed):
            return f"nothing changed under {', '.join(check.when_changed)}"
    if check.tool and not shutil.which(check.tool):
        return f"`{check.tool}` not on PATH"
    if check.needs_marts and (why := missing_marts()):
        return f"{why}; build them with `cd transform && uv run dbt build`"
    return None


def _run(args: list[str], cwd: Path, env: dict[str, str], out: list[str]) -> int:
    exe = shutil.which(args[0]) or args[0]  # Windows: finds uv.exe, terraform.exe
    proc = subprocess.run(
        [exe, *args[1:]],
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    out.append(proc.stdout)
    return proc.returncode


def run_check(check: Check, scratch: Path, out: list[str]) -> int | None:
    """Exit code, or None when skipped (the reason in `out`). Output goes to `out`."""
    if why := skip_reason(check):
        out.append(why)
        return None
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", **check.env}
    if check.key == "evaluator":
        # A throwaway DuckDB file and target dir, as on the runner: the dev
        # database and transform/target (partial parse, manifest) stay untouched
        env["DBT_DUCKDB_PATH"] = str(scratch / "evaluator.duckdb")
        env["DBT_TARGET_PATH"] = str(scratch / "evaluator-target")
        env["DBT_LOG_PATH"] = str(scratch / "evaluator-logs")
    # CI fetches main first; offline, compare with the last fetched main
    if check.key == "contract-versioning" and _run(
        ["git", "fetch", "--no-tags", "--quiet", "origin", "main"], ROOT, env, out
    ):
        out.append("git fetch failed: comparing with the last fetched origin/main\n")
    return _run(local_args(check), ROOT / check.cwd, env, out)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--only", nargs="+", choices=[c.key for c in CHECKS], help="run these checks only")
    parser.add_argument("--no-cache", action="store_true", help="run every check, even one that passed on this tree")
    parser.add_argument("--list", action="store_true", help="print the checks and the CI steps they mirror")
    opts = parser.parse_args(argv)

    checks = [c for c in CHECKS if not opts.only or c.key in opts.only]
    if opts.list:
        for c in checks:
            print(f"{c.key:20} lane {c.lane:10} CI job {c.job!r}, step {c.step!r}: {' '.join(local_args(c))}")
        return 0

    if any(c.needs_dbt_packages for c in checks) and not (ROOT / "transform" / "dbt_packages").is_dir():
        print("transform/dbt_packages missing: running `dbt deps` (as CI does)", flush=True)
        if code := subprocess.run([shutil.which("uv") or "uv", "run", "dbt", "deps"], cwd=ROOT / "transform").returncode:
            return code

    lanes: dict[str, list[Check]] = {}
    for c in checks:
        lanes.setdefault(c.lane, []).append(c)
    failed: list[tuple[Check, int, str]] = []
    stop = threading.Event()
    lock = threading.Lock()
    started = time.monotonic()

    directory = None if opts.no_cache else cache_dir()
    tree = None if opts.no_cache else tree_hash()
    main_sha = _git("rev-parse", "origin/main") or ""
    keys: dict[str, str] = {}
    if tree and directory:
        keys = {c.key: cache_key(c, tree, tool_versions(c), main_sha) for c in checks if c.cache != "never"}

    with tempfile.TemporaryDirectory(prefix="ci-local-") as tmp:

        def lane(items: list[Check]) -> None:
            for c in items:
                if stop.is_set():
                    return
                t, out = time.monotonic(), []
                key = keys.get(c.key)
                if key and cache_hit(directory, key):
                    with lock:
                        print(f"cached  {c.key} (passed on this tree)", flush=True)
                    continue
                code = run_check(c, Path(tmp), out)
                if code == 0 and key:
                    cache_store(directory, key, c)
                with lock:
                    if code is None:
                        print(f"SKIPPED {c.key}: {''.join(out)} (CI still runs it)", flush=True)
                    elif code:
                        failed.append((c, code, "".join(out)))
                        stop.set()
                    else:
                        print(f"ok      {c.key} ({time.monotonic() - t:.0f} s)", flush=True)

        print(f"ci-local: {len(checks)} checks in {len(lanes)} lanes", flush=True)
        threads = [threading.Thread(target=lane, args=(items,)) for items in lanes.values()]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

    for c, code, output in failed:
        print(f"\n{'=' * 70}\n{c.key}: output\n{'=' * 70}\n{output.rstrip()}")
        what = f"which CI runs as job {c.job!r}, step {c.step!r}" if c.job else "a local-only guard"
        print(
            f"\nFAILED: {c.key}, {what} (exit {code}).\n"
            + (f"{c.hint}\n" if c.hint else "")
            + "Fix it, or skip on purpose with `git push --no-verify`."
        )
    if failed:
        return failed[0][1]
    print(f"ci-local: {len(checks)} checks passed in {time.monotonic() - started:.0f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
