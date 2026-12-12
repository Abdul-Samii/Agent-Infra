"""Child process for integration tests. Failpoints are only wired here."""

import asyncio
import sys
import time
from contextlib import closing
from pathlib import Path

from agentinfra.config import Scheduling
from agentinfra.execution.engine import DurableMock, Worker
from agentinfra.execution.scheduler import Scheduler
from agentinfra.queue.sqlite import LocalQueue
from agentinfra.storage.artifacts import Artifacts
from agentinfra.storage.sqlite import SQLite, StateError


class ObservedStore(SQLite):
    def commit_step(self, *args, **kwargs):
        try:
            super().commit_step(*args, **kwargs)
        except StateError as error:
            if str(error) == "ownership_lost":
                print("stale_commit_rejected", flush=True)
            raise


class SlowFirstCall(DurableMock):
    async def complete(self, messages, tools, attempt_id, limits):
        if len(messages) == 2:
            print("provider_started", flush=True)
            await asyncio.sleep(0.6)
        return await super().complete(messages, tools, attempt_id, limits)


class BatchMock(DurableMock):
    async def complete(self, messages, tools, attempt_id, limits):
        if len(messages) == 2:
            await asyncio.sleep(0.15)
        return await super().complete(messages, tools, attempt_id, limits)


def main() -> None:
    directory = Path(sys.argv[1])
    target = sys.argv[2]
    cursor_target = int(sys.argv[3])
    mode = sys.argv[4] if len(sys.argv) > 4 else "kill"

    def failpoint(name: str, cursor: int) -> None:
        if name == target and (cursor_target < 0 or cursor == cursor_target):
            print(f"{name}:{cursor}", flush=True)
            if mode == "release":
                sys.stdin.readline()
            else:
                while True:
                    time.sleep(60)

    with (
        closing(ObservedStore(directory)) as store,
        closing(LocalQueue(directory / "queue.sqlite3")) as queue,
    ):
        worker = Worker(
            store,
            Artifacts(directory / "artifacts"),
            failpoint=failpoint,
            provider={"graceful": SlowFirstCall, "batch": BatchMock}.get(mode, DurableMock)(),
        )
        print("ready", flush=True)
        if mode in ("standby", "batch"):
            sys.stdin.readline()
        asyncio.run(
            Scheduler(store, queue, worker, Scheduling.from_env()).serve(
                once=mode not in ("poll", "standby", "batch")
            )
        )


if __name__ == "__main__":
    main()
