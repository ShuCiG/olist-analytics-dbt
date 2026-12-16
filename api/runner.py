"""Runs jobs as subprocesses and moves them through the state machine.

No shell and no free-form arguments: the command is built from validated fields, and both
the pipeline and dbt run against the local DuckDB file, never a cloud warehouse. DuckDB takes
one writing process, so those two kinds share a queue with a single worker.
"""

import contextlib
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Protocol

import psutil

from api.models import JobKind, JobStatus
from api.settings import Settings
from api.store import IllegalTransition, JobRow, JobStore

TAIL_CHARS = 2000
DUCKDB_WRITERS = frozenset({JobKind.pipeline, JobKind.dbt_build})


class Runner(Protocol):
    def submit(self, job_id: str) -> None: ...

    def cancel(self, job_id: str) -> None:
        """Stop the job's process if one is running (the store has already marked the job cancelled)."""
        ...

    def shutdown(self) -> None: ...


class NotConfigured(Exception):
    """The job needs something this deployment does not have."""


def build_command(job: JobRow, settings: Settings) -> tuple[list[str], Path, str | None]:
    """argv, working directory and the artifact the job leaves behind (repo path)."""
    root = settings.repo_root
    if job.kind is JobKind.pipeline:
        argv = [sys.executable, "ingestion/pipeline.py", "--destination", "duckdb"]
        if job.params.get("until"):
            argv += ["--until", str(job.params["until"])]
        return argv, root, None
    if job.kind is JobKind.dbt_build:
        dbt = shutil.which("dbt")
        if dbt is None:
            raise NotConfigured("dbt is not installed in this environment")
        argv = [dbt, "build"]
        if job.params.get("select"):
            argv += ["--select", str(job.params["select"])]
        return argv, root / "transform", "transform/target/run_results.json"
    if settings.olist_csv_dir is None:
        raise NotConfigured("OLIST_CSV_DIR is not set")
    argv = [sys.executable, "-m", "tsql_parity.run", "--csv-dir", str(settings.olist_csv_dir)]
    if job.params.get("skip_load"):
        argv.append("--skip-load")
    return argv, root, "tsql_parity/report.md"


def kill_tree(pid: int) -> None:
    """Kill the process and what it started (dbt and the pipeline start children)."""
    if sys.platform == "win32":
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)], capture_output=True, check=False)
    else:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGKILL)


def kill_orphan(pid: int, started: float) -> None:
    """Kill what a job of an earlier service process left running.

    A pid is reused, so the process is killed only if it started when the job's did. On POSIX the
    job's process group can outlive its leader; a pid that no process has is then still the group's,
    unless the machine was rebooted since.
    """
    try:
        process = psutil.Process(pid)
        if abs(process.create_time() - started) > 1:
            return
    except psutil.NoSuchProcess:
        if sys.platform != "win32" and started > psutil.boot_time():
            kill_tree(pid)
        return
    kill_tree(pid)
    with contextlib.suppress(psutil.NoSuchProcess, psutil.TimeoutExpired):
        process.wait(timeout=10)


class SubprocessRunner:
    def __init__(self, store: JobStore, settings: Settings, clock: Callable[[], float] = time.time) -> None:
        self.store = store
        self.settings = settings
        self.clock = clock
        self.pool = ThreadPoolExecutor(max_workers=settings.workers, thread_name_prefix="job")
        self.duckdb_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="duckdb-job")
        self._lock = threading.Lock()
        self._processes: dict[str, subprocess.Popen[str]] = {}
        self._cancelled: set[str] = set()

    def submit(self, job_id: str) -> None:
        job = self.store.get(job_id)
        pool = self.duckdb_pool if job is not None and job.kind in DUCKDB_WRITERS else self.pool
        pool.submit(self._run, job_id)

    def cancel(self, job_id: str) -> None:
        with self._lock:
            self._cancelled.add(job_id)
            process = self._processes.get(job_id)
        if process is not None:
            kill_tree(process.pid)

    def shutdown(self) -> None:
        for pool in (self.pool, self.duckdb_pool):
            pool.shutdown(wait=False, cancel_futures=True)

    def _move(self, job_id: str, new: JobStatus, result: dict[str, Any] | None = None) -> JobRow | None:
        """Move the job; None if it was cancelled in the meantime (the cancel wins, the run is dropped)."""
        try:
            return self.store.transition(job_id, new, now=self.clock(), result=result)
        except IllegalTransition as error:
            if error.old is JobStatus.cancelled:
                return None
            raise

    def _run(self, job_id: str) -> None:
        try:
            while True:
                job = self._move(job_id, JobStatus.running)
                if job is None:
                    return
                result = self._attempt(job)
                if result["exit_code"] == 0:
                    self._move(job_id, JobStatus.succeeded, result)
                    return
                if job.attempts >= self.settings.max_attempts:
                    self._move(job_id, JobStatus.failed, result)
                    return
                if self._move(job_id, JobStatus.queued) is None:
                    return
        finally:
            with self._lock:
                self._cancelled.discard(job_id)

    def _attempt(self, job: JobRow) -> dict[str, Any]:
        try:
            argv, cwd, artifact = build_command(job, self.settings)
        except NotConfigured as error:
            return {"exit_code": None, "summary": str(error), "output_tail": "", "artifact": None}
        process = subprocess.Popen(
            argv,
            cwd=cwd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            start_new_session=sys.platform != "win32",
        )
        with contextlib.suppress(psutil.NoSuchProcess):  # already over: nothing to clean up later
            self.store.set_process(job.id, process.pid, psutil.Process(process.pid).create_time())
        with self._lock:
            self._processes[job.id] = process
            cancelled = job.id in self._cancelled
        if cancelled:  # cancel came between "running" and the start of the process
            kill_tree(process.pid)
        try:
            stdout, stderr = process.communicate(timeout=self.settings.job_timeout_seconds)
        except subprocess.TimeoutExpired:
            kill_tree(process.pid)
            process.communicate()
            return {
                "exit_code": None,
                "summary": f"timed out after {self.settings.job_timeout_seconds} s",
                "output_tail": "",
                "artifact": artifact,
            }
        finally:
            with self._lock:
                self._processes.pop(job.id, None)
        ok = process.returncode == 0
        return {
            "exit_code": process.returncode,
            "summary": f"{job.kind.value} {'succeeded' if ok else 'failed'} (attempt {job.attempts})",
            "output_tail": (stdout + stderr)[-TAIL_CHARS:],
            "artifact": artifact,
        }
