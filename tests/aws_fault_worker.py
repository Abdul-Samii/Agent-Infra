import asyncio
import os
import signal
from contextlib import ExitStack

from agentinfra.aws.clients import AWSSettings
from agentinfra.aws.runtime import aws_artifacts, aws_queue, aws_state
from agentinfra.config import Scheduling
from agentinfra.execution.engine import Worker
from agentinfra.execution.scheduler import Scheduler


def failpoint(name: str, cursor: int) -> None:
    if name == os.environ.get("AGENTINFRA_TEST_BOUNDARY", "after_effect_commit"):
        print(f"{name}:{cursor}", flush=True)
        signal.pause()


def main() -> None:
    settings = AWSSettings.from_env()
    if settings.backend != "emulator":
        raise RuntimeError("fault test requires emulator mode")
    with ExitStack() as stack:
        state = stack.enter_context(aws_state(settings))
        artifacts = stack.enter_context(aws_artifacts(settings))
        queue = stack.enter_context(aws_queue(settings))
        worker = Worker(state, artifacts, failpoint=failpoint)
        asyncio.run(
            Scheduler(
                state,
                queue,
                worker,
                Scheduling.from_env(),
                reconcile_inline=False,
            ).serve()
        )


if __name__ == "__main__":
    main()
