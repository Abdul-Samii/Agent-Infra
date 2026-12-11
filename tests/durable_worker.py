"""Child process for integration tests. Failpoints are only wired here."""

import asyncio
import sys
import time
from contextlib import closing
from pathlib import Path

from agentinfra.execution.engine import Worker
from agentinfra.storage.artifacts import Artifacts
from agentinfra.storage.sqlite import SQLite


def main() -> None:
    directory = Path(sys.argv[1])
    target = sys.argv[2]
    cursor_target = int(sys.argv[3])

    def failpoint(name: str, cursor: int) -> None:
        if name == target and (cursor_target < 0 or cursor == cursor_target):
            print(f"{name}:{cursor}", flush=True)
            while True:
                time.sleep(60)

    with closing(SQLite(directory)) as store:
        asyncio.run(Worker(store, Artifacts(directory / "artifacts"), failpoint=failpoint).once())


if __name__ == "__main__":
    main()
