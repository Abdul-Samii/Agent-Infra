import fcntl
import json
import sqlite3
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from agentinfra.storage.protocols import Record

VERSION = 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY, version INTEGER NOT NULL, fixture TEXT NOT NULL, digest TEXT NOT NULL,
    config TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, status TEXT NOT NULL,
    reason TEXT, created_at TEXT NOT NULL, deadline REAL NOT NULL,
    cursor INTEGER NOT NULL DEFAULT 0, pending_model INTEGER,
    model_attempts INTEGER NOT NULL DEFAULT 0, tool_attempts INTEGER NOT NULL DEFAULT 0, report TEXT
);
CREATE TABLE IF NOT EXISTS requests (
    key_hash TEXT PRIMARY KEY, input_hash TEXT NOT NULL, run_id TEXT NOT NULL REFERENCES runs(id)
);
CREATE TABLE IF NOT EXISTS dispatch (
    run_id TEXT NOT NULL REFERENCES runs(id), generation INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING', PRIMARY KEY (run_id, generation)
);
CREATE TABLE IF NOT EXISTS steps (
    run_id TEXT NOT NULL REFERENCES runs(id), cursor INTEGER NOT NULL, id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL, input_hash TEXT NOT NULL, artifact TEXT NOT NULL,
    committed_at TEXT NOT NULL,
    PRIMARY KEY (run_id, cursor)
);
CREATE TABLE IF NOT EXISTS attempts (
    id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(id), cursor INTEGER NOT NULL,
    ordinal INTEGER NOT NULL, status TEXT NOT NULL, input_bound INTEGER NOT NULL,
    output_bound INTEGER NOT NULL, request_id TEXT, input_tokens INTEGER, output_tokens INTEGER,
    created_at TEXT NOT NULL, reason TEXT, UNIQUE (run_id, ordinal)
);
CREATE TABLE IF NOT EXISTS effects (
    id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(id), input_hash TEXT NOT NULL,
    receipt TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS effect_counts (
    run_id TEXT PRIMARY KEY REFERENCES runs(id), value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(id), time TEXT NOT NULL,
    kind TEXT NOT NULL, cursor INTEGER NOT NULL, detail TEXT
);
"""


class StateError(ValueError):
    pass


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


class SQLite:
    def __init__(self, directory: Path, *, initialize: bool = True):
        self.directory = directory
        db = directory / "state.sqlite3"
        if initialize:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            self.db = sqlite3.connect(db, timeout=5, isolation_level=None)
        else:
            self.db = sqlite3.connect(
                db.resolve().as_uri() + "?mode=ro",
                uri=True,
                timeout=5,
                isolation_level=None,
            )
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.execute("PRAGMA busy_timeout = 5000")
        if initialize:
            self.db.execute("PRAGMA journal_mode = WAL")
            self.db.execute("PRAGMA synchronous = FULL")
            self.db.executescript(SCHEMA)

    def close(self) -> None:
        self.db.close()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    @contextmanager
    def worker_lock(self) -> Iterator[None]:
        with (self.directory / "worker.lock").open("ab") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise StateError("worker_busy") from None
            yield

    def event(self, run_id: str, kind: str, cursor: int = 0, detail: str | None = None) -> None:
        self.db.execute(
            "INSERT INTO events(run_id,time,kind,cursor,detail) VALUES (?,?,?,?,?)",
            (run_id, now_iso(), kind, cursor, detail),
        )

    def get(self, run_id: str) -> Record:
        run = self.db.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if run is None:
            raise StateError("unknown_run")
        return dict(run)

    def submit(
        self,
        key_hash: str,
        input_hash: str,
        fixture: str,
        digest: str,
        config: str,
        duration: float,
    ) -> tuple[str, bool]:
        with self.transaction():
            existing = self.db.execute(
                "SELECT * FROM requests WHERE key_hash = ?",
                (key_hash,),
            ).fetchone()
            if existing is not None:
                if existing["input_hash"] != input_hash:
                    raise StateError("request_conflict")
                return existing["run_id"], False
            run_id = str(uuid4())
            self.db.execute(
                """INSERT INTO runs(id,version,fixture,digest,config,provider,model,status,
                   created_at,deadline) VALUES (?,?,?,?,?, 'mock','fixture-v1','QUEUED',?,?)""",
                (run_id, VERSION, fixture, digest, config, now_iso(), time.time() + duration),
            )
            self.db.execute("INSERT INTO requests VALUES (?,?,?)", (key_hash, input_hash, run_id))
            self.db.execute("INSERT INTO dispatch(run_id,generation) VALUES (?,1)", (run_id,))
            self.event(run_id, "run_created")
            self.event(run_id, "dispatch_pending")
            return run_id, True

    def next_run(self) -> str | None:
        with self.transaction():
            row = self.db.execute(
                """SELECT r.id, r.status, r.cursor FROM runs r JOIN dispatch d ON d.run_id = r.id
                   WHERE r.status IN ('QUEUED','RUNNING') AND d.status='PENDING'
                   ORDER BY r.status = 'RUNNING' DESC, r.created_at, r.id LIMIT 1"""
            ).fetchone()
            if row is None:
                return None
            run_id = row["id"]
            self._recover(row)
            self.db.execute("UPDATE runs SET status='RUNNING' WHERE id=?", (run_id,))
            self.event(run_id, "worker_started", row["cursor"])
            return run_id

    def _recover(self, row: sqlite3.Row) -> None:
        if row["status"] == "RUNNING":
            updated = self.db.execute(
                """UPDATE attempts SET status='AMBIGUOUS', reason='worker_lost'
                   WHERE run_id=? AND status='RESERVED'""",
                (row["id"],),
            ).rowcount
            self.event(row["id"], "worker_interrupted", row["cursor"], str(updated))

    def reconcile(self, limit: int = 100) -> int:
        with self.worker_lock(), self.transaction():
            rows = self.db.execute(
                "SELECT * FROM runs WHERE status='RUNNING' ORDER BY created_at,id LIMIT ?",
                (limit,),
            ).fetchall()
            for row in rows:
                self._recover(row)
                self.db.execute("UPDATE runs SET status='QUEUED' WHERE id=?", (row["id"],))
                self.event(row["id"], "dispatch_reconciled", row["cursor"])
            return len(rows)

    def steps(self, run_id: str) -> list[Record]:
        return [
            dict(row)
            for row in self.db.execute(
                "SELECT * FROM steps WHERE run_id=? ORDER BY cursor",
                (run_id,),
            )
        ]

    def status(self, run_id: str) -> Record:
        self.db.execute("BEGIN")
        try:
            run = self.get(run_id)
            counts = dict(
                self.db.execute(
                    """SELECT count(CASE WHEN status='AMBIGUOUS' THEN 1 END) AS ambiguous_attempts,
                          count(CASE WHEN status='RESERVED' THEN 1 END) AS reserved_attempts,
                          coalesce(sum(input_bound), 0) AS reserved_input_units,
                          coalesce(sum(output_bound), 0) AS reserved_output_units
                   FROM attempts WHERE run_id=?""",
                    (run_id,),
                ).fetchone()
            )
            generation = self.db.execute(
                "SELECT max(generation) FROM dispatch WHERE run_id=?",
                (run_id,),
            ).fetchone()[0]
            count = self.db.execute(
                "SELECT value FROM effect_counts WHERE run_id=?",
                (run_id,),
            ).fetchone()
        finally:
            self.db.execute("ROLLBACK")
        run.pop("config")
        return {
            **run,
            **counts,
            "generation": generation,
            "effect_count": count[0] if count else 0,
            "known_usage": None,
        }

    def events(self, run_id: str, after: int, limit: int) -> list[dict]:
        self.get(run_id)
        return [
            dict(row)
            for row in self.db.execute(
                "SELECT * FROM events WHERE run_id=? AND id>? ORDER BY id LIMIT ?",
                (run_id, after, limit),
            )
        ]

    def _current(self, run_id: str, cursor: int, *, check_deadline: bool = True) -> Record:
        row = self.get(run_id)
        if row["status"] != "RUNNING" or row["cursor"] != cursor:
            raise StateError("stale_step")
        if check_deadline and time.time() >= row["deadline"]:
            raise StateError("deadline")
        return row

    def reserve_model(
        self,
        run_id: str,
        cursor: int,
        max_calls: int,
        max_retries: int,
        input_bound: int,
        output_bound: int,
    ) -> tuple[str, int]:
        with self.transaction():
            row = self._current(run_id, cursor)
            if row["model_attempts"] >= max_calls:
                raise StateError("model_limit")
            previous = self.db.execute(
                """SELECT reason FROM attempts WHERE run_id=? AND cursor=?
                   ORDER BY ordinal DESC LIMIT ?""",
                (run_id, cursor, max_retries + 1),
            ).fetchall()
            if len(previous) > max_retries:
                raise StateError(previous[0]["reason"] or "retry_limit")
            ordinal = row["model_attempts"] + 1
            attempt_id = str(uuid4())
            self.db.execute(
                """INSERT INTO attempts(
                       id,run_id,cursor,ordinal,status,input_bound,output_bound,created_at
                   ) VALUES (?,?,?,?,'RESERVED',?,?,?)""",
                (attempt_id, run_id, cursor, ordinal, input_bound, output_bound, now_iso()),
            )
            self.db.execute("UPDATE runs SET model_attempts=? WHERE id=?", (ordinal, run_id))
            self.event(run_id, "attempt_reserved", cursor, attempt_id)
            return attempt_id, ordinal

    def set_attempt_failure(
        self,
        run_id: str,
        cursor: int,
        attempt_id: str,
        reason: str,
        ambiguous: bool,
    ) -> None:
        with self.transaction():
            self._current(run_id, cursor, check_deadline=False)
            status = "AMBIGUOUS" if ambiguous else "FAILED"
            self._finish_attempt(run_id, cursor, attempt_id, status, reason=reason)
            self.event(run_id, "attempt_" + status.lower(), cursor, reason)

    def _finish_attempt(
        self,
        run_id: str,
        cursor: int,
        attempt_id: str,
        status: str,
        *,
        reason: str | None = None,
        request_id: str | None = None,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
    ) -> None:
        count = self.db.execute(
            """UPDATE attempts SET status=?,reason=?,request_id=?,input_tokens=?,output_tokens=?
               WHERE id=? AND run_id=? AND cursor=? AND status='RESERVED'""",
            (status, reason, request_id, input_tokens, output_tokens, attempt_id, run_id, cursor),
        ).rowcount
        if count != 1:
            raise StateError("stale_attempt")

    def reserve_tool(self, run_id: str, cursor: int, maximum: int) -> None:
        with self.transaction():
            row = self._current(run_id, cursor)
            if row["tool_attempts"] >= maximum:
                raise StateError("tool_limit")
            self.db.execute("UPDATE runs SET tool_attempts=tool_attempts+1 WHERE id=?", (run_id,))
            self.event(run_id, "tool_reserved", cursor)

    def commit_step(
        self,
        run_id: str,
        cursor: int,
        kind: str,
        input_hash: str,
        artifact: str,
        pending_model: int | None,
        *,
        attempt_id: str | None = None,
        request_id: str | None = None,
        usage: tuple[int, int] | None = None,
    ) -> None:
        with self.transaction():
            self._current(run_id, cursor)
            self._step(run_id, cursor, kind, input_hash, artifact)
            if attempt_id is not None:
                self._finish_attempt(
                    run_id,
                    cursor,
                    attempt_id,
                    "RECORDED",
                    request_id=request_id,
                    input_tokens=usage[0] if usage else None,
                    output_tokens=usage[1] if usage else None,
                )
            self.db.execute(
                "UPDATE runs SET cursor=cursor+1,pending_model=? WHERE id=?",
                (pending_model, run_id),
            )

    def _step(self, run_id: str, cursor: int, kind: str, input_hash: str, artifact: str) -> None:
        self.db.execute(
            "INSERT INTO steps VALUES (?,?,?,?,?,?,?)",
            (run_id, cursor, f"{run_id}:{cursor}:{kind}", kind, input_hash, artifact, now_iso()),
        )
        self.event(run_id, "step_committed", cursor, kind)

    def receipt(self, run_id: str, effect_id: str, input_hash: str) -> dict | None:
        row = self.db.execute(
            "SELECT input_hash,receipt FROM effects WHERE id=? AND run_id=?",
            (effect_id, run_id),
        ).fetchone()
        if row is None:
            return None
        if row["input_hash"] != input_hash:
            raise StateError("effect_conflict")
        return json.loads(row["receipt"])

    def effect(self, run_id: str, cursor: int, effect_id: str, input_hash: str) -> dict:
        with self.transaction():
            self._current(run_id, cursor)
            receipt = self.receipt(run_id, effect_id, input_hash)
            if receipt is not None:
                return receipt
            value = self.db.execute(
                """INSERT INTO effect_counts VALUES (?,1)
                   ON CONFLICT(run_id) DO UPDATE SET value=value+1 RETURNING value""",
                (run_id,),
            ).fetchone()[0]
            receipt = {"effect_id": effect_id, "value": value}
            self.db.execute(
                "INSERT INTO effects VALUES (?,?,?,?,?)",
                (effect_id, run_id, input_hash, json.dumps(receipt), now_iso()),
            )
            self.event(run_id, "tool_effect_committed", cursor)
            return receipt

    def finish(
        self,
        run_id: str,
        cursor: int,
        reason: str,
        *,
        artifact: str | None = None,
        input_hash: str | None = None,
    ) -> None:
        with self.transaction():
            self._current(run_id, cursor, check_deadline=artifact is not None)
            self.db.execute(
                """UPDATE attempts SET status='AMBIGUOUS',reason=? WHERE run_id=?
                   AND status='RESERVED'""",
                (reason, run_id),
            )
            if (artifact is None) != (input_hash is None):
                raise StateError("invalid_terminal_record")
            if artifact is not None:
                self._step(run_id, cursor, "FINAL", input_hash, artifact)
                cursor += 1
            status = "SUCCEEDED" if artifact is not None else "FAILED"
            self.db.execute(
                """UPDATE runs SET cursor=?,status=?,reason=?,report=?,pending_model=NULL
                   WHERE id=?""",
                (cursor, status, reason, artifact, run_id),
            )
            self.event(run_id, "completed" if artifact else "failed", cursor, reason)
