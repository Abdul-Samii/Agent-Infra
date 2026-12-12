"""Run and verify the deterministic local recovery matrix."""

import argparse
import hashlib
import json
import os
import platform
import random
import selectors
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from agentinfra.config import Scheduling, Settings
from agentinfra.execution.engine import submit, workload_digest
from agentinfra.storage.sqlite import SQLite
from agentinfra.tools.registry import Registry
from experiments.analyze import lines, report_markdown, summarize, verify_row

BASELINES = ("stateless", "checkpoint", "full")
FAULTS = (
    ("after_model_response", 2),
    ("after_model_commit", 2),
    ("after_tool_response", 3),
    ("after_tool_commit", 3),
    ("after_artifact_write", 9),
    ("after_terminal_commit", 9),
)
SETTINGS = Settings(run_seconds=45)
SCHEDULING = Scheduling(
    lease_seconds=0.7,
    visibility_seconds=0.8,
    heartbeat_seconds=0.2,
    poll_seconds=0.025,
    repair_grace_seconds=0.1,
)
ROOT = Path(__file__).resolve().parents[1]
TIMEOUT = 15


def document(path: Path, payload: dict) -> None:
    with path.open("x") as stream:
        json.dump(payload, stream, indent=2)
        stream.write("\n")


def manifest(seed: int, controls: int, repeats: int) -> dict:
    rng = random.Random(seed)
    trials = []
    for fault in (None, *FAULTS):
        for index in range(controls if fault is None else repeats):
            baselines = list(BASELINES)
            rng.shuffle(baselines)
            for baseline in baselines:
                label = fault[0] if fault else "no_fault"
                trials.append(
                    {
                        "trial_id": f"{label}-{index}-{baseline}",
                        "baseline": baseline,
                        "fixture": "safe" if index % 2 == 0 else "unsafe",
                        "fault": list(fault) if fault else None,
                        "effect": False,
                    }
                )
    for index in range(repeats):
        trials.append(
            {
                "trial_id": f"effect-{index}",
                "baseline": "full",
                "fixture": "unsafe",
                "fault": ["after_effect_commit", 1],
                "effect": True,
            }
        )
    sources = sorted(
        [*ROOT.glob("agentinfra/**/*.py"), *ROOT.glob("experiments/*.py"), ROOT / "uv.lock"]
    )
    return {
        "version": 1,
        "provider": "mock",
        "seed": seed,
        "commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "source_sha256": {
            str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sources
        },
        "workload_hashes": {
            name: workload_digest(Registry(name, 65536)) for name in ("safe", "unsafe")
        },
        "settings": SETTINGS.model_dump(),
        "scheduling": SCHEDULING.model_dump(),
        "delay_seconds": 0.015,
        "subprocess_timeout_s": TIMEOUT,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "aws_region": None,
        "provider_price": None,
        "trials": trials,
    }


def process(path: Path, spec: dict, phase: str, fault: bool) -> tuple[int, str, int | None]:
    command = [sys.executable, "-m", "experiments.worker", str(path), json.dumps(spec), phase]
    env = {"PATH": os.defpath, "PYTHONUNBUFFERED": "1"}
    with subprocess.Popen(
        command,
        cwd=ROOT,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as child:
        injected = None
        try:
            if fault:
                with selectors.DefaultSelector() as selector:
                    selector.register(child.stdout, selectors.EVENT_READ)
                    if not selector.select(TIMEOUT):
                        raise TimeoutError
                    line = child.stdout.readline()
                if line.strip() != "barrier":
                    raise RuntimeError("barrier_not_reached")
                injected = time.time_ns()
                child.kill()
            output, _ = child.communicate(timeout=TIMEOUT)
            return child.returncode, output, injected
        except subprocess.TimeoutExpired as error:
            raise TimeoutError from error
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=5)


def evidence(path: Path, run_id: str | None) -> tuple[list[dict], list[dict], list[dict]]:
    if run_id is None:
        return [], [], []
    with closing(SQLite(path, initialize=False)) as state:
        return (
            state.steps(run_id),
            [
                dict(row)
                for row in state.db.execute("SELECT * FROM effects WHERE run_id=?", (run_id,))
            ],
            state.events(run_id, 0, 100),
        )


def attempt(path: Path, trial: dict, config: dict) -> tuple[dict, list[dict]]:
    start = time.time_ns()
    started = time.monotonic()
    run_id = None
    spec = {**trial, **{key: config[key] for key in ("settings", "scheduling", "delay_seconds")}}
    prefix, steps, effects, state_events = [], [], [], []
    injection, result, report, error = None, None, None, None
    first_exit, replacement_exit = None, None
    trace = path / "trace.jsonl"
    try:
        if trial["baseline"] != "stateless":
            with closing(SQLite(path)) as state:
                run_id, _ = submit(state, trial["fixture"], trial["trial_id"], SETTINGS)
                deadline = state.get(run_id)["deadline"]
        else:
            deadline = start / 1e9 + SETTINGS.run_seconds
        spec.update(run_id=run_id, deadline=deadline)
        first_exit, output, injection = process(path, spec, "initial", trial["fault"] is not None)
        if trial["fault"] is not None:
            if first_exit != -9:
                raise RuntimeError("unexpected_initial_exit")
            prefix, _, _ = evidence(path, run_id)
            before = lines(trace)
            spec["prior_models"] = sum(event["kind"] == "model_dispatch" for event in before)
            spec["prior_tools"] = sum(event["kind"] == "after_tool_response" for event in before)
            replacement_exit, output, _ = process(path, spec, "replacement", False)
        exit_code = replacement_exit if trial["fault"] is not None else first_exit
        if exit_code != 0:
            raise RuntimeError(f"worker_exit_{exit_code}")
        result = json.loads(output)
        report = result["report"]
    except TimeoutError:
        error = "timeout"
    except RuntimeError as failure:
        error = str(failure)
    except (OSError, sqlite3.Error, ValueError, KeyError) as failure:
        error = type(failure).__name__
    end = time.time_ns()
    elapsed = time.monotonic() - started
    try:
        steps, effects, state_events = evidence(path, run_id)
        events = lines(trace) if trace.exists() else []
    except (OSError, sqlite3.Error, ValueError) as failure:
        error = error or type(failure).__name__
        events = []
    progress = next(
        (
            event["time_ns"]
            for event in events
            if event["phase"] == "replacement"
            and event["kind"]
            in ("after_model_commit", "after_tool_commit", "after_terminal_commit")
        ),
        None,
    )
    lease = next(
        (
            event
            for event in state_events
            if event["kind"] == "lease_acquired" and event.get("fence") == 2
        ),
        None,
    )
    detect = next((event for event in state_events if event["kind"] == "worker_interrupted"), None)
    status = result["status"] if result else None
    row = {
        **trial,
        "started_ns": start,
        "ended_ns": end,
        "duration_s": elapsed,
        "initial_exit": first_exit,
        "replacement_exit": replacement_exit,
        "injection_ns": injection,
        "run_id": status["id"] if status else run_id,
        "status": status,
        "report": report,
        "state_events": state_events,
        "steps": steps,
        "prefix": prefix,
        "effects": effects,
        "error": error,
        "worker_ids": sorted({event["pid"] for event in events}),
        "lease_acquired_s": event_latency(lease, injection),
        "failure_detected_s": event_latency(detect, injection),
        "first_resumed_progress_s": (progress - injection) / 1e9
        if progress and injection
        else None,
        "recovery_latency_s": (
            (progress - injection) / 1e9
            if progress and injection and trial["baseline"] != "stateless"
            else None
        ),
        "storage_bytes": sum(
            file.stat().st_size for file in path.rglob("*") if file.is_file() and file != trace
        ),
        "provider_usage": None,
        "aws_model_request_cost_usd": 0,
        "local_compute_cost": None,
    }
    row["verdict"] = verify_row(row, events)
    return row, events


def event_latency(event: dict | None, origin: int | None) -> float | None:
    if event is None or origin is None:
        return None
    return datetime.fromisoformat(event["time"]).timestamp() - origin / 1e9


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--seed", type=int, default=20261212)
    parser.add_argument(
        "--quick", action="store_true", help="One run per cell for harness smoke checks"
    )
    args = parser.parse_args()
    root = args.directory.resolve()
    if args.verify:
        computed = summarize(root)
        if computed != json.loads((root / "summary.json").read_text()):
            raise ValueError("stored summary differs from recomputed summary")
        print(json.dumps({key: computed[key] for key in ("attempted", "passed", "failed")}))
        return int(computed["failed"] > 0)

    root.mkdir(parents=True)
    config = manifest(args.seed, 1 if args.quick else 10, 1 if args.quick else 5)
    document(root / "manifest.json", config)
    (root / "manifest.json").chmod(0o444)
    with (
        (root / "trials.jsonl").open("x") as trials,
        (root / "events.jsonl").open("x") as event_log,
    ):
        for trial in config["trials"]:
            with TemporaryDirectory(prefix="trial-", dir=root) as temporary:
                row, events = attempt(Path(temporary), trial, config)
                for event in events:
                    event_log.write(json.dumps({"trial_id": trial["trial_id"], **event}) + "\n")
                trials.write(json.dumps(row) + "\n")
                trials.flush()
                event_log.flush()
                print(
                    trial["trial_id"], "PASS" if row["verdict"]["success"] else "FAIL", flush=True
                )
    summary = summarize(root)
    document(root / "summary.json", summary)
    (root / "report.md").write_text(report_markdown(summary))
    document(
        root / "costs.json",
        {
            "aws_requests": 0,
            "paid_model_requests": 0,
            "request_cost_usd": 0,
            "local_compute_cost": None,
            "local_compute_cost_reason": "energy and host cost unmeasured",
        },
    )
    document(
        root / "cleanup.json",
        {
            "trial_stores_remaining": len(list(root.glob("trial-*"))),
            "aws_resources_created": 0,
        },
    )
    return int(summary["failed"] > 0)


if __name__ == "__main__":
    raise SystemExit(main())
