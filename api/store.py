"""Job state, idempotency keys, used nonces and API clients with their secrets in SQLite.

One connection per call: the file is the only shared state, so two workers (or two requests
at once) meet in the SQLite write lock, not in Python. `BEGIN IMMEDIATE` takes that lock up
front, which is what makes "same key, two requests at once" end in one job.
"""

import json
import sqlite3
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from api.clients import Client, Role
from api.models import JobKind, JobStatus

MAX_ACTIVE_SECRETS = 2  # one client may hold two live secrets, so a rotation needs no downtime
LAST_USED_RESOLUTION = 60.0  # seconds; `last_used_at` is written at most this often per secret

# Forward only. running -> queued is the one way back: a failed attempt that will be retried;
# attempts only ever grows, and succeeded / failed / cancelled are final.
ALLOWED: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.queued: frozenset({JobStatus.running, JobStatus.cancelled}),
    JobStatus.running: frozenset({JobStatus.succeeded, JobStatus.failed, JobStatus.queued, JobStatus.cancelled}),
    JobStatus.succeeded: frozenset(),
    JobStatus.failed: frozenset(),
    JobStatus.cancelled: frozenset(),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    params TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    started_at REAL,
    finished_at REAL,
    result TEXT,
    owner TEXT,
    pid INTEGER,
    pid_started REAL
);
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key TEXT PRIMARY KEY,
    body_hash TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs (id)
);
CREATE TABLE IF NOT EXISTS nonces (
    nonce TEXT PRIMARY KEY,
    seen_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS clients (
    id TEXT PRIMARY KEY,
    role TEXT NOT NULL,
    created_at REAL NOT NULL,
    revoked_at REAL
);
CREATE TABLE IF NOT EXISTS client_secrets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_id TEXT NOT NULL REFERENCES clients (id),
    secret TEXT NOT NULL,
    created_at REAL NOT NULL,
    last_used_at REAL,
    revoked_at REAL
);
"""


class IllegalTransition(Exception):
    def __init__(self, job_id: str, old: JobStatus, new: JobStatus) -> None:
        super().__init__(f"job {job_id}: {old.value} -> {new.value} is not allowed")
        self.old = old
        self.new = new


class IdempotencyConflict(Exception):
    """The key was used before with a different request."""


class ClientExists(Exception):
    """A client with this id exists (live or revoked): ids are not reused."""


class UnknownClient(Exception):
    """No client with this id, or no such secret of it."""


class TooManySecrets(Exception):
    """The client already holds MAX_ACTIVE_SECRETS live secrets."""


class WouldLockOut(Exception):
    """The change would leave a client with no live secret, or the service with no live admin."""


@dataclass(frozen=True)
class SecretRow:
    id: int
    created_at: float
    last_used_at: float | None
    revoked_at: float | None


@dataclass(frozen=True)
class ClientRow:
    id: str
    role: Role
    created_at: float
    revoked_at: float | None
    secrets: tuple[SecretRow, ...]


@dataclass(frozen=True)
class JobRow:
    id: str
    kind: JobKind
    params: dict[str, Any]
    status: JobStatus
    owner: str | None
    attempts: int
    created_at: float
    started_at: float | None
    finished_at: float | None
    result: dict[str, Any] | None


def _row(r: sqlite3.Row) -> JobRow:
    return JobRow(
        id=r["id"],
        kind=JobKind(r["kind"]),
        params=json.loads(r["params"]),
        status=JobStatus(r["status"]),
        owner=r["owner"],
        attempts=r["attempts"],
        created_at=r["created_at"],
        started_at=r["started_at"],
        finished_at=r["finished_at"],
        result=json.loads(r["result"]) if r["result"] else None,
    )


class JobStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=15)
        try:
            db.execute("PRAGMA journal_mode=WAL")  # readers do not block the writer; persists in the file
            db.executescript(SCHEMA)
            # Columns that a file made by an older version lacks
            existing = {row[1] for row in db.execute("PRAGMA table_info(jobs)")}
            for column, kind in (("owner", "TEXT"), ("pid", "INTEGER"), ("pid_started", "REAL")):
                if column not in existing:
                    db.execute(f"ALTER TABLE jobs ADD COLUMN {column} {kind}")
        finally:
            db.close()

    @contextmanager
    def _tx(self) -> Generator[sqlite3.Connection]:
        db = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
        finally:
            db.close()

    def ping(self) -> None:
        with self._tx() as db:
            db.execute("SELECT 1 FROM jobs LIMIT 1")

    def create_job(
        self, *, key: str, body_hash: str, kind: JobKind, params: dict[str, Any], now: float, owner: str | None = None
    ) -> tuple[JobRow, bool]:
        """The job for this key; True if it was created now. Same key, other body: IdempotencyConflict.

        Keys belong to the client: the caller passes `owner` and the same key from another client is another key.
        """
        key = f"{owner}:{key}" if owner else key
        with self._tx() as db:
            known = db.execute(
                "SELECT i.body_hash, j.* FROM idempotency_keys i JOIN jobs j ON j.id = i.job_id WHERE i.key = ?",
                (key,),
            ).fetchone()
            if known is not None:
                if known["body_hash"] != body_hash:
                    raise IdempotencyConflict(key)
                return _row(known), False
            job_id = str(uuid.uuid4())
            db.execute(
                "INSERT INTO jobs (id, kind, params, status, created_at, owner) VALUES (?, ?, ?, ?, ?, ?)",
                (job_id, kind.value, json.dumps(params, sort_keys=True), JobStatus.queued.value, now, owner),
            )
            db.execute(
                "INSERT INTO idempotency_keys (key, body_hash, job_id) VALUES (?, ?, ?)", (key, body_hash, job_id)
            )
            return self._get(db, job_id), True

    @staticmethod
    def _get(db: sqlite3.Connection, job_id: str) -> JobRow:
        found = db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if found is None:
            raise KeyError(job_id)
        return _row(found)

    def get(self, job_id: str) -> JobRow | None:
        with self._tx() as db:
            try:
                return self._get(db, job_id)
            except KeyError:
                return None

    def transition(
        self, job_id: str, new: JobStatus, *, now: float, result: dict[str, Any] | None = None
    ) -> JobRow:
        """Move a job along ALLOWED; KeyError for an unknown job, IllegalTransition otherwise."""
        with self._tx() as db:
            current = self._get(db, job_id)
            if new not in ALLOWED[current.status]:
                raise IllegalTransition(job_id, current.status, new)
            if new is JobStatus.running:
                db.execute(
                    "UPDATE jobs SET status = ?, attempts = attempts + 1, started_at = ? WHERE id = ?",
                    (new.value, now, job_id),
                )
            elif new is JobStatus.queued:
                db.execute("UPDATE jobs SET status = ? WHERE id = ?", (new.value, job_id))
            else:
                db.execute(
                    "UPDATE jobs SET status = ?, finished_at = ?, result = ? WHERE id = ?",
                    (new.value, now, json.dumps(result) if result is not None else None, job_id),
                )
            return self._get(db, job_id)

    def set_process(self, job_id: str, pid: int, started: float) -> None:
        """Remember the job's process, so that a restart can kill what a crash left behind."""
        with self._tx() as db:
            db.execute("UPDATE jobs SET pid = ?, pid_started = ? WHERE id = ?", (pid, started, job_id))

    def process_of(self, job_id: str) -> tuple[int, float] | None:
        """Pid and start time of the job's last process."""
        with self._tx() as db:
            row = db.execute("SELECT pid, pid_started FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return (row["pid"], row["pid_started"]) if row and row["pid"] is not None else None

    def cancel(self, job_id: str, *, now: float, by: str) -> tuple[JobRow, bool]:
        """Cancel a queued or running job; True if it changed now.

        A cancelled job asked again is returned as it is (False). A succeeded or failed job
        raises IllegalTransition. The check and the update share one transaction, so a job
        that finishes at the same moment is either cancelled or finished, never both.
        """
        with self._tx() as db:
            current = self._get(db, job_id)
            if current.status is JobStatus.cancelled:
                return current, False
            if JobStatus.cancelled not in ALLOWED[current.status]:
                raise IllegalTransition(job_id, current.status, JobStatus.cancelled)
            result = {"exit_code": None, "summary": f"cancelled by {by}", "output_tail": "", "artifact": None}
            db.execute(
                "UPDATE jobs SET status = ?, finished_at = ?, result = ? WHERE id = ?",
                (JobStatus.cancelled.value, now, json.dumps(result), job_id),
            )
            return self._get(db, job_id), True

    def unfinished(self) -> list[JobRow]:
        with self._tx() as db:
            rows = db.execute(
                "SELECT * FROM jobs WHERE status IN (?, ?) ORDER BY created_at",
                (JobStatus.queued.value, JobStatus.running.value),
            ).fetchall()
        return [_row(r) for r in rows]

    def use_nonce(self, nonce: str, *, now: float, window_seconds: int) -> bool:
        """Record a nonce; False if it was seen inside the window (a replay)."""
        with self._tx() as db:
            # A nonce older than the window cannot pass the timestamp check any more
            db.execute("DELETE FROM nonces WHERE seen_at < ?", (now - 2 * window_seconds,))
            seen = db.execute("SELECT 1 FROM nonces WHERE nonce = ?", (nonce,)).fetchone()
            if seen is not None:
                return False
            db.execute("INSERT INTO nonces (nonce, seen_at) VALUES (?, ?)", (nonce, now))
            return True

    # --- Clients and secrets -------------------------------------------------------------------

    def seed_clients(self, clients: tuple[Client, ...], *, now: float) -> None:
        """Insert clients from the environment that the store does not know yet.

        A known client is left alone, so a rotation or a revoke made through the API is not undone by
        the old value in `API_CLIENTS` at the next start.
        """
        with self._tx() as db:
            for client in clients:
                if db.execute("SELECT 1 FROM clients WHERE id = ?", (client.id,)).fetchone() is not None:
                    continue
                db.execute(
                    "INSERT INTO clients (id, role, created_at) VALUES (?, ?, ?)", (client.id, client.role.name, now)
                )
                db.execute(
                    "INSERT INTO client_secrets (client_id, secret, created_at) VALUES (?, ?, ?)",
                    (client.id, client.secret.decode(), now),
                )

    def has_live_admin(self) -> bool:
        with self._tx() as db:
            return self._live_admins(db) > 0

    @staticmethod
    def _live_admins(db: sqlite3.Connection, *, besides: str | None = None) -> int:
        row = db.execute(
            "SELECT count(*) FROM clients c WHERE c.role = ? AND c.revoked_at IS NULL AND c.id IS NOT ? "
            "AND EXISTS (SELECT 1 FROM client_secrets s WHERE s.client_id = c.id AND s.revoked_at IS NULL)",
            (Role.admin.name, besides),
        ).fetchone()
        return int(row[0])

    def live_secrets(self, client_id: str) -> tuple[Role, list[tuple[int, bytes]]] | None:
        """Role and live secrets of a client; None for an unknown or revoked client."""
        with self._tx() as db:
            client = db.execute("SELECT role FROM clients WHERE id = ? AND revoked_at IS NULL", (client_id,)).fetchone()
            if client is None:
                return None
            rows = db.execute(
                "SELECT id, secret FROM client_secrets WHERE client_id = ? AND revoked_at IS NULL ORDER BY id",
                (client_id,),
            ).fetchall()
        return Role[client["role"]], [(r["id"], r["secret"].encode()) for r in rows]

    def touch_secret(self, secret_id: int, *, now: float) -> None:
        """Remember when a secret was last used, so the owner can see an old one gone quiet before revoking it."""
        with self._tx() as db:
            db.execute(
                "UPDATE client_secrets SET last_used_at = ? WHERE id = ? AND (last_used_at IS NULL OR last_used_at < ?)",
                (now, secret_id, now - LAST_USED_RESOLUTION),
            )

    def list_clients(self) -> list[ClientRow]:
        with self._tx() as db:
            clients = db.execute("SELECT * FROM clients ORDER BY id").fetchall()
            secrets = db.execute("SELECT * FROM client_secrets ORDER BY id").fetchall()
        by_client: dict[str, list[SecretRow]] = {}
        for s in secrets:
            by_client.setdefault(s["client_id"], []).append(
                SecretRow(s["id"], s["created_at"], s["last_used_at"], s["revoked_at"])
            )
        return [
            ClientRow(c["id"], Role[c["role"]], c["created_at"], c["revoked_at"], tuple(by_client.get(c["id"], [])))
            for c in clients
        ]

    def create_client(self, client: Client, *, now: float) -> int:
        """A new client with its first secret; returns the secret's id. ClientExists for a used id."""
        with self._tx() as db:
            if db.execute("SELECT 1 FROM clients WHERE id = ?", (client.id,)).fetchone() is not None:
                raise ClientExists(client.id)
            db.execute("INSERT INTO clients (id, role, created_at) VALUES (?, ?, ?)", (client.id, client.role.name, now))
            return self._insert_secret(db, client.id, client.secret, now)

    @staticmethod
    def _insert_secret(db: sqlite3.Connection, client_id: str, secret: bytes, now: float) -> int:
        cursor = db.execute(
            "INSERT INTO client_secrets (client_id, secret, created_at) VALUES (?, ?, ?)",
            (client_id, secret.decode(), now),
        )
        assert cursor.lastrowid is not None
        return cursor.lastrowid

    def add_secret(self, client_id: str, secret: bytes, *, now: float) -> int:
        """Start a rotation: a second live secret. UnknownClient, TooManySecrets."""
        with self._tx() as db:
            if db.execute("SELECT 1 FROM clients WHERE id = ? AND revoked_at IS NULL", (client_id,)).fetchone() is None:
                raise UnknownClient(client_id)
            live = db.execute(
                "SELECT count(*) FROM client_secrets WHERE client_id = ? AND revoked_at IS NULL", (client_id,)
            ).fetchone()[0]
            if live >= MAX_ACTIVE_SECRETS:
                raise TooManySecrets(client_id)
            return self._insert_secret(db, client_id, secret, now)

    def revoke_secret(self, client_id: str, secret_id: int, *, now: float) -> bool:
        """End a rotation: the secret stops working at once. True if it changed now.

        UnknownClient for a secret that is not the client's; WouldLockOut for its only live secret
        (revoke the client instead).
        """
        with self._tx() as db:
            found = db.execute(
                "SELECT revoked_at FROM client_secrets WHERE id = ? AND client_id = ?", (secret_id, client_id)
            ).fetchone()
            if found is None:
                raise UnknownClient(f"{client_id}/{secret_id}")
            if found["revoked_at"] is not None:
                return False
            live = db.execute(
                "SELECT count(*) FROM client_secrets WHERE client_id = ? AND revoked_at IS NULL", (client_id,)
            ).fetchone()[0]
            if live <= 1:
                raise WouldLockOut(client_id)
            db.execute("UPDATE client_secrets SET revoked_at = ? WHERE id = ?", (now, secret_id))
            return True

    def revoke_client(self, client_id: str, *, now: float) -> bool:
        """Revoke a client and all its secrets. True if it changed now. UnknownClient, WouldLockOut (last live admin)."""
        with self._tx() as db:
            found = db.execute("SELECT role, revoked_at FROM clients WHERE id = ?", (client_id,)).fetchone()
            if found is None:
                raise UnknownClient(client_id)
            if found["revoked_at"] is not None:
                return False
            if found["role"] == Role.admin.name and self._live_admins(db, besides=client_id) == 0:
                raise WouldLockOut(client_id)
            db.execute("UPDATE clients SET revoked_at = ? WHERE id = ?", (now, client_id))
            db.execute(
                "UPDATE client_secrets SET revoked_at = ? WHERE client_id = ? AND revoked_at IS NULL", (now, client_id)
            )
            return True
