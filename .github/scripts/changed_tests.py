"""Run the tests that belong to the Python files of a commit (pre-commit hook, D154).

The full suite (~17 min) runs once, at push, in `ci_local.py`. A commit gets the quick answer:
a changed `tests/test_x.py` runs itself, a changed `x.py` or `x_feed.py` runs `tests/test_x.py`
when that file exists. A file with no matching test runs nothing here (push covers it). Tests
listed in SLOW are left to the push as well.

    uv run python .github/scripts/changed_tests.py ingestion/holidays_feed.py tests/test_fx_feed.py
"""

import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TESTS = ROOT / "tests"
SLOW = frozenset({"test_pipeline.py"})  # 9 min: push only


def tests_for(paths: list[str]) -> list[str]:
    """Test files (repo-relative, sorted) that stand for the changed `paths`."""
    found: set[str] = set()
    for raw in paths:
        path = Path(raw)
        if path.suffix != ".py":
            continue
        name = path.name if path.parent.name == "tests" and path.name.startswith("test_") else f"test_{path.stem}.py"
        if name in SLOW or not (TESTS / name).is_file():
            continue
        found.add(f"tests/{name}")
    return sorted(found)


def main(argv: list[str]) -> int:
    files = tests_for([a.replace("\\", "/") for a in argv])
    if not files:
        print("changed_tests: no matching test file, the full suite runs at push")
        return 0
    print(f"changed_tests: {', '.join(files)}", flush=True)
    uv = shutil.which("uv") or "uv"
    return subprocess.run([uv, "run", "pytest", "-q", *files], cwd=ROOT).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
