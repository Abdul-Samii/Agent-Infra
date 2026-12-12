import argparse
import asyncio
import json
import os
import re
import sqlite3
import sys
import time
from contextlib import ExitStack, closing
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from agentinfra.agent.loop import demo
from agentinfra.aws.clients import AWSSettings
from agentinfra.aws.runtime import (
    AWSReconciler,
    aws_artifacts,
    aws_queue,
    aws_state,
    bootstrap_emulator,
)
from agentinfra.config import Scheduling, Settings
from agentinfra.execution.engine import Worker, digest, replay_dead_letter, submit
from agentinfra.execution.scheduler import Reconciler, Scheduler
from agentinfra.models import Report
from agentinfra.queue.sqlite import LocalQueue
from agentinfra.storage.artifacts import ArtifactError, Artifacts
from agentinfra.storage.lifecycle import ACTIONS
from agentinfra.storage.sqlite import SQLite, StateError
from agentinfra.timeline import read_timeline, render_timeline
from agentinfra.tools.registry import ToolError


def main() -> int:
    parser = argparse.ArgumentParser(prog="agentinfra")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path(os.environ.get("AGENTINFRA_DATA_DIR", "out/state")),
        help="Local SQLite and artifact directory",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    audit = commands.add_parser("demo", help="Audit a bundled synthetic fixture offline")
    audit.add_argument("--fixture", choices=("safe", "unsafe"), required=True)
    audit.add_argument("--provider", choices=("mock",), default="mock")
    audit.add_argument("--output", type=Path, required=True)
    submission = commands.add_parser("submit", help="Submit a durable synthetic audit")
    submission.add_argument("--fixture", choices=("safe", "unsafe"), required=True)
    submission.add_argument("--provider", choices=("mock",), default="mock")
    submission.add_argument("--request-id", required=True, type=request_id)
    for name in ("status", "events", "report", "timeline"):
        command = commands.add_parser(name)
        command.add_argument("run_id", type=UUID)
        if name == "timeline":
            command.add_argument("--json", action="store_true")
        if name == "events":
            command.add_argument("--after", type=int, default=0)
            command.add_argument("--limit", type=int, default=100)
    for name in (*ACTIONS, "replay-dlq"):
        command = commands.add_parser(name)
        command.add_argument("run_id", type=UUID)
        if name == "resume":
            command.add_argument("--request-id", required=True, type=request_id)
    worker = commands.add_parser("worker")
    worker.add_argument("--once", action="store_true", help="Poll for at most one delivery")
    repair = commands.add_parser("reconcile")
    repair.add_argument("--watch", action="store_true")
    commands.add_parser("bootstrap-emulator")
    server = commands.add_parser("serve", help="Run the loopback HTTP API")
    server.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    if args.command == "events" and not (0 <= args.after < 2**63 and 1 <= args.limit <= 100):
        parser.error("events requires a valid --after and --limit between 1 and 100")
    if args.command == "demo":
        return run_demo(args)
    try:
        backend = AWSSettings.from_env()
    except ValidationError:
        return command_error("invalid_backend_config")
    if args.command == "serve":
        if not 1 <= args.port <= 65535:
            parser.error("--port must be between 1 and 65535")
        import uvicorn

        from agentinfra.api import create_app

        uvicorn.run(
            create_app(args.data_dir, backend),
            host="0.0.0.0"
            if backend.backend == "emulator" and os.getenv("AGENTINFRA_CONTAINER_API") == "1"
            else "127.0.0.1",
            port=args.port,
            proxy_headers=False,
            access_log=False,
        )
        return 0
    return durable_command(args, backend)


def request_id(value: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", value):
        raise argparse.ArgumentTypeError("request IDs must be 1–128 ASCII letters, digits, _ or -")
    return value


def durable_command(args: argparse.Namespace, backend: AWSSettings) -> int:
    read_only = args.command in ("status", "events", "report", "timeline")
    try:
        remote = backend.backend != "sqlite"
        if args.command == "bootstrap-emulator":
            bootstrap_emulator(backend, Scheduling.from_env())
            print(json.dumps({"status": "ready"}))
            return 0
        if read_only and not remote and not (args.data_dir / "state.sqlite3").is_file():
            raise StateError("unknown_run")
        with ExitStack() as stack:
            store = stack.enter_context(
                aws_state(backend)
                if remote
                else closing(SQLite(args.data_dir, initialize=not read_only))
            )
            if args.command == "submit":
                run_id, created = submit(store, args.fixture, args.request_id, Settings.from_env())
                output = {"run_id": run_id, "created": created}
            elif args.command in ACTIONS:
                key = digest(args.request_id.encode()) if args.command == "resume" else None
                output = store.control(str(args.run_id), args.command, key)
            elif args.command == "replay-dlq":
                run_id, created = replay_dead_letter(store, str(args.run_id))
                output = {"run_id": run_id, "created": created}
            elif args.command in ("worker", "reconcile"):
                settings = Scheduling.from_env()
                queue = stack.enter_context(
                    aws_queue(backend, reconcile=args.command == "reconcile")
                    if remote
                    else closing(LocalQueue(args.data_dir / "queue.sqlite3"))
                )
                if args.command == "worker":
                    artifacts = (
                        stack.enter_context(aws_artifacts(backend))
                        if remote
                        else Artifacts(args.data_dir / "artifacts")
                    )
                    worker = Worker(store, artifacts)
                    scheduler = Scheduler(
                        store, queue, worker, settings, reconcile_inline=not remote
                    )
                    run_id = asyncio.run(scheduler.serve(once=args.once))
                    output = store.status(run_id) if run_id else {"status": "idle"}
                else:
                    reconciler = (
                        AWSReconciler(store, queue, settings)
                        if remote
                        else Reconciler(store, queue, settings)
                    )
                    output = reconciler.run()
                    while args.watch:
                        if any(output.values()):
                            print(json.dumps(output), flush=True)
                        time.sleep(max(0.1, settings.poll_seconds))
                        output = reconciler.run()
            elif args.command == "timeline":
                output = read_timeline(store, str(args.run_id))
                if not args.json:
                    print(render_timeline(output))
                    return 0
            elif args.command == "status":
                output = store.status(str(args.run_id))
            elif args.command == "events":
                output = store.events(str(args.run_id), args.after, args.limit)
            else:
                run = store.get(str(args.run_id))
                if run["status"] != "SUCCEEDED" or not run["report"]:
                    raise StateError("report_unavailable")
                artifacts = (
                    stack.enter_context(aws_artifacts(backend))
                    if remote
                    else Artifacts(args.data_dir / "artifacts", initialize=False)
                )
                output = Report.model_validate_json(artifacts.get(run["report"])).model_dump()
            print(json.dumps(output))
            return int(args.command == "worker" and output.get("status") == "FAILED")
    except (StateError, ArtifactError) as error:
        return command_error(str(error))
    except ValidationError:
        return command_error(
            "invalid_config"
            if args.command in ("submit", "worker", "reconcile")
            else "invalid_state"
        )
    except (sqlite3.Error, OSError, ToolError, ClientError, BotoCoreError):
        return command_error("local_storage_error")


def command_error(reason: str) -> int:
    print(json.dumps({"reason": reason}), file=sys.stderr)
    return 1


def run_demo(args: argparse.Namespace) -> int:
    try:
        settings = Settings.from_env()
    except ValidationError:
        print(json.dumps({"reason": "invalid_config"}), file=sys.stderr)
        return 2

    run = asyncio.run(demo(args.fixture, settings))
    print(run.model_dump_json(exclude={"report"}))
    if run.report is None:
        return 1
    temp_path = None
    try:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=args.output.parent,
            delete=False,
        ) as stream:
            temp_path = Path(stream.name)
            stream.write(run.model_dump_json(indent=2) + "\n")
        temp_path.replace(args.output)
    except OSError:
        print(json.dumps({"reason": "output_error"}), file=sys.stderr)
        return 1
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    return 0
