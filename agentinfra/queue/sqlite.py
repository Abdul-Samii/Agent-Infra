import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import Field

from agentinfra.models import Schema
from agentinfra.storage.local import connect, transaction

MAX_MESSAGE_BYTES = 512

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL, run_id TEXT, generation INTEGER,
    available REAL NOT NULL, receipt TEXT UNIQUE, deliveries INTEGER NOT NULL DEFAULT 0,
    dead_reason TEXT, dead_at REAL, inspect_after REAL, inspected INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS messages_available ON messages(available,id) WHERE dead_reason IS NULL;
CREATE INDEX IF NOT EXISTS messages_run ON messages(run_id,generation) WHERE dead_reason IS NULL;
CREATE INDEX IF NOT EXISTS dead_pending ON messages(inspect_after,id)
    WHERE dead_reason IS NOT NULL AND inspected=0;
"""


class Message(Schema):
    run_id: UUID
    generation: Annotated[int, Field(ge=1, le=2**31 - 1)]
    version: Literal[1] = 1


@dataclass(frozen=True)
class Delivery:
    id: int | str
    payload: str
    receipt: str
    count: int


@dataclass(frozen=True)
class DeadLetter:
    id: int
    run_id: str | None
    generation: int | None
    reason: str


class LocalQueue:
    def __init__(self, path: Path, *, clock: Callable[[], float] = time.time):
        self.db = connect(path)
        self.db.executescript(SCHEMA)
        self.clock = clock

    def close(self) -> None:
        self.db.close()

    def send(self, message: Message, delay: float = 0) -> int:
        return self._send(message.model_dump_json(), str(message.run_id), message.generation, delay)

    def _send(
        self,
        payload: str,
        run_id: str | None = None,
        generation: int | None = None,
        delay: float = 0,
    ) -> int:
        if len(payload.encode()) > MAX_MESSAGE_BYTES:
            raise ValueError("oversized_queue_message")
        return self.db.execute(
            "INSERT INTO messages(payload,run_id,generation,available) VALUES (?,?,?,?)",
            (payload, run_id, generation, self.clock() + delay),
        ).lastrowid

    def receive(self, visibility: float, maximum: int) -> Delivery | None:
        with transaction(self.db):
            now = self.clock()
            # Bound housekeeping even when a backlog consists entirely of exhausted messages.
            self.db.execute(
                """UPDATE messages SET dead_reason='delivery_exhausted',dead_at=?,inspect_after=?,
                       receipt=NULL WHERE id IN (SELECT id FROM messages
                       WHERE dead_reason IS NULL AND available<=? AND deliveries>=?
                       ORDER BY available,id LIMIT 100)""",
                (now, now, now, maximum),
            )
            row = self.db.execute(
                """SELECT id,payload,deliveries FROM messages
                   WHERE dead_reason IS NULL AND available<=? AND deliveries<?
                   ORDER BY available,id LIMIT 1""",
                (now, maximum),
            ).fetchone()
            if row is None:
                return None
            receipt = str(uuid4())
            self.db.execute(
                "UPDATE messages SET available=?,receipt=?,deliveries=deliveries+1 WHERE id=?",
                (now + visibility, receipt, row["id"]),
            )
            return Delivery(row["id"], row["payload"], receipt, row["deliveries"] + 1)

    def extend(self, receipt: str, visibility: float) -> bool:
        with transaction(self.db):
            now = self.clock()
            return (
                self.db.execute(
                    """UPDATE messages SET available=? WHERE receipt=? AND available>?
                   AND dead_reason IS NULL""",
                    (now + visibility, receipt, now),
                ).rowcount
                == 1
            )

    def defer(self, receipt: str, delay: float) -> bool:
        with transaction(self.db):
            now = self.clock()
            return (
                self.db.execute(
                    """UPDATE messages SET available=?,receipt=NULL WHERE receipt=? AND available>?
                   AND dead_reason IS NULL""",
                    (now + delay, receipt, now),
                ).rowcount
                == 1
            )

    def acknowledge(self, receipt: str) -> bool:
        with transaction(self.db):
            return (
                self.db.execute(
                    "DELETE FROM messages WHERE receipt=? AND available>? AND dead_reason IS NULL",
                    (receipt, self.clock()),
                ).rowcount
                == 1
            )

    def quarantine(self, receipt: str, reason: str) -> bool:
        with transaction(self.db):
            now = self.clock()
            return (
                self.db.execute(
                    """UPDATE messages SET dead_reason=?,dead_at=?,inspect_after=?,receipt=NULL
                   WHERE receipt=? AND available>? AND dead_reason IS NULL""",
                    (reason, now, now, receipt, now),
                ).rowcount
                == 1
            )

    def has_live(self, run_id: str, generation: int) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM messages WHERE run_id=? AND generation=? "
                "AND dead_reason IS NULL LIMIT 1",
                (run_id, generation),
            ).fetchone()
            is not None
        )

    def has_dead(self, run_id: str, generation: int) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM messages WHERE run_id=? AND generation=? "
                "AND dead_reason IS NOT NULL AND inspected=0 LIMIT 1",
                (run_id, generation),
            ).fetchone()
            is not None
        )

    def dead_letters(self, limit: int) -> list[DeadLetter]:
        return [
            DeadLetter(row["id"], row["run_id"], row["generation"], row["dead_reason"])
            for row in self.db.execute(
                """SELECT id,run_id,generation,dead_reason FROM messages
                   WHERE dead_reason IS NOT NULL AND inspected=0 AND inspect_after<=?
                   ORDER BY inspect_after,id LIMIT ?""",
                (self.clock(), limit),
            )
        ]

    def mark_inspected(self, id_: int, retry_after: float | None = None) -> None:
        if retry_after is None:
            self.db.execute("UPDATE messages SET inspected=1 WHERE id=?", (id_,))
        else:
            self.db.execute(
                "UPDATE messages SET inspect_after=? WHERE id=?",
                (self.clock() + retry_after, id_),
            )
