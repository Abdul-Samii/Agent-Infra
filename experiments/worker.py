"""Isolated subprocess entry point for the local recovery evaluation."""

import asyncio
import json
import os
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path

from agentinfra.agent.providers import MockProvider
from agentinfra.config import Scheduling, Settings
from agentinfra.execution.engine import DurableMock, Worker, digest, submit
from agentinfra.execution.scheduler import Scheduler
from agentinfra.queue.sqlite import LocalQueue
from agentinfra.storage.artifacts import ArtifactError, Artifacts
from agentinfra.storage.sqlite import SQLite


class DirectState(SQLite):
    """Single-writer checkpoint baseline, started and restarted by the supervisor."""

    def __init__(self, path: Path, volatile: bool):
        if not volatile:
            super().__init__(path)
            return
        self.clock = time.time
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys = ON")
        self._initialize()

    def start(self, run_id: str) -> None:
        with self.transaction():
            self._mark_ambiguous(run_id, "worker_lost")
            self.db.execute("UPDATE runs SET status='RUNNING' WHERE id=?", (run_id,))

    def _owns(self, row, lease):
        return row["status"] == "RUNNING"

    lease = None


class MemoryArtifacts:
    def __init__(self):
        self.items: dict[str, bytes] = {}

    def put(self, data: bytes, limit: int = 65536) -> str:
        if len(data) > limit:
            raise ArtifactError("artifact_size")
        key = digest(data)
        self.items[key] = data
        return key

    def get(self, key: str, limit: int = 65536) -> bytes:
        data = self.items[key]
        if len(data) > limit or digest(data) != key:
            raise ArtifactError("artifact_integrity")
        return data


async def run(path: Path, spec: dict, phase: str) -> None:
    config = Settings.model_validate(spec["settings"])
    baseline = spec["baseline"]
    store = SQLite(path) if baseline == "full" else DirectState(path, baseline == "stateless")
    provider = DurableMock() if spec["effect"] else MockProvider()
    artifacts = MemoryArtifacts() if baseline == "stateless" else Artifacts(path / "artifacts")
    trace = path / "trace.jsonl"

    def emit(kind: str, cursor: int, **extra) -> None:
        event = {
            "time_ns": time.time_ns(),
            "phase": phase,
            "pid": os.getpid(),
            "kind": kind,
            "cursor": cursor,
            **extra,
        }
        with trace.open("a") as out:
            out.write(json.dumps(event) + "\n")

    def hit(kind: str, cursor: int) -> None:
        emit(kind, cursor)
        if phase == "initial" and [kind, cursor] == spec["fault"]:
            print("barrier", flush=True)
            sys.stdin.readline()

    with closing(store):
        if baseline == "stateless":
            run_id, _ = submit(store, spec["fixture"], spec["trial_id"], config)
            store.db.execute(
                """UPDATE runs SET deadline=?,model_attempts=?,tool_attempts=? WHERE id=?""",
                (spec["deadline"], spec.get("prior_models", 0), spec.get("prior_tools", 0), run_id),
            )
        else:
            run_id = spec["run_id"]

        class ObservedMock(MockProvider):
            async def complete(self, messages, tools, attempt_id, limits):
                emit("model_dispatch", store.get(run_id)["cursor"])
                await asyncio.sleep(spec["delay_seconds"])
                return await provider.complete(messages, tools, attempt_id, limits)

        worker = Worker(store, artifacts, provider=ObservedMock(), failpoint=hit)
        if baseline == "full":
            with closing(LocalQueue(path / "queue.sqlite3")) as queue:
                scheduler = Scheduler(
                    store, queue, worker, Scheduling.model_validate(spec["scheduling"])
                )
                while store.get(run_id)["status"] not in ("SUCCEEDED", "FAILED"):
                    await scheduler.poll()
                    if store.get(run_id)["status"] not in ("SUCCEEDED", "FAILED"):
                        await asyncio.sleep(spec["scheduling"]["poll_seconds"])
                if phase == "replacement" and spec["fault"][0] == "after_terminal_commit":
                    while queue.has_live(run_id, 1):
                        await scheduler.poll()
                        if queue.has_live(run_id, 1):
                            await asyncio.sleep(spec["scheduling"]["poll_seconds"])
        elif store.get(run_id)["status"] not in ("SUCCEEDED", "FAILED"):
            store.start(run_id)
            await worker.execute(run_id, asyncio.Event())
        status = store.status(run_id)
        report = artifacts.get(status["report"]).decode() if status["report"] else None
        print(json.dumps({"status": status, "report": report}), flush=True)


if __name__ == "__main__":
    asyncio.run(run(Path(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3]))
