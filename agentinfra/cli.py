import argparse
import asyncio
import json
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydantic import ValidationError

from agentinfra.agent.loop import demo
from agentinfra.config import Settings


def main() -> int:
    parser = argparse.ArgumentParser(prog="agentinfra")
    commands = parser.add_subparsers(dest="command", required=True)
    audit = commands.add_parser("demo", help="Audit a bundled synthetic fixture offline")
    audit.add_argument("--fixture", choices=("safe", "unsafe"), required=True)
    audit.add_argument("--provider", choices=("mock",), default="mock")
    audit.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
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
