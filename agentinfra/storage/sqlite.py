import json
import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from agentinfra.storage.leases import TERMINAL, Claim, Lease
from agentinfra.storage.local import connect, transaction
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


# M1 databases contain the original columns and pending dispatch records.
SCHEDULER_COLUMNS = {
    "runs": {
        "generation": "INTEGER NOT NULL DEFAULT 1",
        "fence": "INTEGER NOT NULL DEFAULT 0",
        "owner": "TEXT",
        "lease_until": "REAL",
        "repair_after": "REAL NOT NULL DEFAULT 0",
    },
    "dispatch": {
        "attempts": "INTEGER NOT NULL DEFAULT 0",
        "next_try": "REAL NOT NULL DEFAULT 0",
        "last_error": "TEXT",
    },
}


class StateError(ValueError):
    pass


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


class SQLite:
    def __init__(
        self,
        directory: Path,
        *,
        initialize: bool = True,
        clock: Callable[[], float] = time.time,
    ):
        self.directory = directory
        self.clock = clock
        self.lease: Lease | None = None
        self.db = connect(directory / "state.sqlite3", initialize=initialize)
        if initialize:
            self.db.executescript(SCHEMA)
            with self.transaction():
                for table, columns in SCHEDULER_COLUMNS.items():
                    present = {
                        row["name"] for row in self.db.execute(f"PRAGMA table_info({table})")
                    }
                    for name, definition in columns.items():
                        if name not in present:
                            self.db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
                self.db.execute(
                    "CREATE INDEX IF NOT EXISTS dispatch_pending ON dispatch(next_try,run_id) "
                    "WHERE status='PENDING'"
                )
                self.db.execute(
                    "CREATE INDEX IF NOT EXISTS stale_runs ON runs(repair_after,lease_until,id) "
                    "WHERE status='RUNNING'"
                )

    def close(self) -> None:
        self.db.close()

    def transaction(self) -> AbstractContextManager[None]:
        return transaction(self.db)

    @contextmanager
    def owned(self, lease: Lease) -> Iterator[None]:
        if self.lease is not None:
            raise StateError("worker_already_assigned")
        self.lease = lease
        try:
            yield
        finally:
            self.lease = None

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
                (run_id, VERSION, fixture, digest, config, now_iso(), self.clock() + duration),
            )
            self.db.execute("INSERT INTO requests VALUES (?,?,?)", (key_hash, input_hash, run_id))
            self.db.execute("INSERT INTO dispatch(run_id,generation) VALUES (?,1)", (run_id,))
            self.event(run_id, "run_created")
            self.event(run_id, "dispatch_pending")
            return run_id, True

    def claim(
        self,
        run_id: str,
        generation: int,
        owner: str,
        seconds: float,
        max_takeovers: int,
    ) -> Claim:
        with self.transaction():
            row = self.db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if row is None:
                return Claim("missing")
            if row["generation"] != generation or row["status"] in (*TERMINAL, "PAUSED"):
                return Claim("obsolete")
            now = self.clock()
            if row["owner"] is not None and row["lease_until"] > now:
                return Claim("busy", remaining=row["lease_until"] - now)
            if row["deadline"] <= now or row["fence"] > max_takeovers:
                reason = "deadline" if row["deadline"] <= now else "takeover_limit"
                self._fail_unowned(row, reason)
                return Claim("failed")
            if row["status"] == "RUNNING":
                updated = self._mark_ambiguous(run_id, "worker_lost")
                self.event(run_id, "worker_interrupted", row["cursor"], str(updated))
            fence = row["fence"] + 1
            self.db.execute(
                """UPDATE runs SET status='RUNNING',owner=?,fence=?,lease_until=?,repair_after=0
                   WHERE id=?""",
                (owner, fence, now + seconds, run_id),
            )
            self.event(run_id, "lease_acquired", row["cursor"], f"{owner}:{fence}")
            if row["status"] == "RUNNING":
                self.event(run_id, "takeover", row["cursor"], str(fence))
            return Claim("acquired", Lease(run_id, generation, owner, fence))

    def _mark_ambiguous(self, run_id: str, reason: str) -> int:
        return self.db.execute(
            """UPDATE attempts SET status='AMBIGUOUS', reason=?
               WHERE run_id=? AND status='RESERVED'""",
            (reason, run_id),
        ).rowcount

    def renew(self, lease: Lease, seconds: float) -> bool:
        with self.transaction():
            now = self.clock()
            matches = self.db.execute(
                """UPDATE runs SET lease_until=? WHERE id=? AND generation=? AND owner=?
                   AND fence=? AND status='RUNNING' AND lease_until>?""",
                (now + seconds, lease.run_id, lease.generation, lease.owner, lease.fence, now),
            ).rowcount
            if matches:
                row = self.get(lease.run_id)
                self.event(lease.run_id, "lease_renewed", row["cursor"], str(lease.fence))
            return matches == 1

    def release(self, lease: Lease) -> bool:
        with self.transaction():
            row = self.get(lease.run_id)
            if not self._owns(row, lease):
                return False
            self._mark_ambiguous(lease.run_id, "worker_shutdown")
            self.db.execute(
                "UPDATE runs SET status='QUEUED',owner=NULL,lease_until=NULL WHERE id=?",
                (lease.run_id,),
            )
            self.event(lease.run_id, "worker_shutdown", row["cursor"])
            return True

    def _owns(self, row: Record, lease: Lease | None) -> bool:
        return (
            lease is not None
            and row["id"] == lease.run_id
            and row["status"] == "RUNNING"
            and row["owner"] == lease.owner
            and row["fence"] == lease.fence
            and row["generation"] == lease.generation
            and row["lease_until"] > self.clock()
        )

    def pending_dispatches(self, limit: int) -> list[Record]:
        return [
            dict(row)
            for row in self.db.execute(
                """SELECT d.* FROM dispatch d JOIN runs r ON r.id=d.run_id
                   WHERE r.generation=d.generation AND r.status IN ('QUEUED','RUNNING')
                   AND d.status='PENDING' AND d.next_try<=? ORDER BY d.next_try,d.run_id LIMIT ?""",
                (self.clock(), limit),
            )
        ]

    def reserve_dispatch(self, run_id: str, generation: int, maximum: int, retry: float) -> bool:
        with self.transaction():
            now = self.clock()
            return (
                self.db.execute(
                    """UPDATE dispatch SET attempts=attempts+1,next_try=?
                   WHERE run_id=? AND generation=? AND status='PENDING' AND next_try<=?
                   AND attempts<? AND EXISTS (SELECT 1 FROM runs r WHERE r.id=dispatch.run_id
                   AND r.generation=dispatch.generation AND r.status IN ('QUEUED','RUNNING'))""",
                    (now + retry, run_id, generation, now, maximum),
                ).rowcount
                == 1
            )

    def mark_sent(self, run_id: str, generation: int) -> bool:
        with self.transaction():
            changed = self.db.execute(
                """UPDATE dispatch SET status='SENT',last_error=NULL
                   WHERE run_id=? AND generation=? AND status='PENDING'
                   AND EXISTS (SELECT 1 FROM runs r WHERE r.id=dispatch.run_id
                               AND r.generation=dispatch.generation)""",
                (run_id, generation),
            ).rowcount
            if changed:
                self.event(run_id, "dispatch_sent", self.get(run_id)["cursor"])
            return changed == 1

    def dispatch_error(self, run_id: str, generation: int) -> None:
        with self.transaction():
            changed = self.db.execute(
                """UPDATE dispatch SET last_error='send_failed'
                   WHERE run_id=? AND generation=? AND status='PENDING'""",
                (run_id, generation),
            ).rowcount
            if changed:
                self.event(run_id, "dispatch_error", self.get(run_id)["cursor"], "send_failed")

    def dispatch_status(self, run_id: str, generation: int) -> str | None:
        row = self.db.execute(
            "SELECT status FROM dispatch WHERE run_id=? AND generation=?",
            (run_id, generation),
        ).fetchone()
        return row["status"] if row else None

    def stale_runs(self, limit: int, grace: float) -> list[Record]:
        now = self.clock()
        return [
            dict(row)
            for row in self.db.execute(
                """SELECT r.* FROM runs r JOIN dispatch d
                   ON d.run_id=r.id AND d.generation=r.generation
               WHERE r.status='RUNNING' AND r.lease_until<=? AND r.repair_after<=?
               AND d.status='SENT' ORDER BY r.repair_after,r.lease_until,r.id LIMIT ?""",
                (now - grace, now, limit),
            )
        ]

    def defer_repair(self, run_id: str, fence: int, delay: float) -> None:
        self.db.execute(
            "UPDATE runs SET repair_after=? WHERE id=? AND fence=? AND status='RUNNING'",
            (self.clock() + delay, run_id, fence),
        )

    def fail_if_stranded(
        self,
        run_id: str,
        generation: int,
        fence: int,
        cursor: int,
        reason: str,
        *,
        dispatch_status: str,
    ) -> bool:
        with self.transaction():
            row = self.get(run_id)
            if (
                row["generation"] != generation
                or row["fence"] != fence
                or row["cursor"] != cursor
                or row["status"] not in ("QUEUED", "RUNNING")
                or (row["lease_until"] is not None and row["lease_until"] > self.clock())
            ):
                return False
            dispatch = self.db.execute(
                "SELECT status FROM dispatch WHERE run_id=? AND generation=?",
                (run_id, generation),
            ).fetchone()
            if dispatch is None or dispatch["status"] != dispatch_status:
                return False
            self._fail_unowned(row, reason)
            return True

    def _fail_unowned(self, row: Record, reason: str) -> None:
        self._mark_ambiguous(row["id"], reason)
        self.db.execute(
            """UPDATE runs SET status='FAILED',reason=?,owner=NULL,lease_until=NULL,
                   pending_model=NULL WHERE id=?""",
            (reason, row["id"]),
        )
        self.event(row["id"], "failed", row["cursor"], reason)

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
        if not self._owns(row, self.lease):
            raise StateError("ownership_lost")
        if row["cursor"] != cursor:
            raise StateError("stale_step")
        if check_deadline and self.clock() >= row["deadline"]:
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
                """UPDATE runs SET cursor=?,status=?,reason=?,report=?,pending_model=NULL,
                       owner=NULL,lease_until=NULL WHERE id=?""",
                (cursor, status, reason, artifact, run_id),
            )
            self.event(run_id, "completed" if artifact else "failed", cursor, reason)
