import asyncio
import json
import os
import selectors
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

import pytest

from agentinfra.agent.providers import ProviderTimeout
from agentinfra.config import Scheduling, Settings
from agentinfra.execution.engine import DurableMock, Worker, submit
from agentinfra.execution.scheduler import Reconciler, Scheduler
from agentinfra.models import Final, Report
from agentinfra.queue.sqlite import LocalQueue
from agentinfra.storage.artifacts import ArtifactError, Artifacts
from agentinfra.storage.sqlite import SQLite, StateError

CLI = Path(sys.executable).parent / "agentinfra"
CHILD = Path(__file__).with_name("durable_worker.py")
SCHEDULER_ENV = {
    "PATH": str(CLI.parent),
    "AGENTINFRA_LEASE_SECONDS": "1.5",
    "AGENTINFRA_VISIBILITY_SECONDS": "1.5",
    "AGENTINFRA_HEARTBEAT_SECONDS": "0.2",
    "AGENTINFRA_POLL_SECONDS": "0.04",
    "AGENTINFRA_REPAIR_GRACE_SECONDS": "0.1",
}


def run_worker(store, provider=None):
    artifacts = Artifacts(store.directory / "artifacts")
    with (
        closing(SQLite(store.directory)) as worker_store,
        closing(LocalQueue(store.directory / "queue.sqlite3")) as queue,
    ):
        worker = Worker(worker_store, artifacts, provider=provider)
        return asyncio.run(Scheduler(worker_store, queue, worker, Scheduling.from_env()).poll())


def command(directory, *args, expected=0):
    result = subprocess.run(
        [CLI, "--data-dir", directory, *args],
        capture_output=True,
        timeout=30,
        env=SCHEDULER_ENV,
    )
    assert result.returncode == expected, (result.stdout, result.stderr)
    return json.loads(result.stdout if expected == 0 else result.stderr or result.stdout)


@pytest.fixture
def store(tmp_path):
    with closing(SQLite(tmp_path / "state")) as store:
        yield store


def wait_line(child, timeout=40):
    deadline = time.monotonic() + timeout
    buffer = bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(child.stdout, selectors.EVENT_READ)
        while time.monotonic() < deadline:
            if not selector.select(max(0, deadline - time.monotonic())):
                break
            byte = os.read(child.stdout.fileno(), 1)
            if byte in (b"", b"\n"):
                return buffer.decode()
            buffer.extend(byte)
    pytest.fail("child did not reach expected barrier before timeout")


def kill_at(directory, point, cursor=-1, while_stopped=None):
    with subprocess.Popen(
        [sys.executable, CHILD, directory, point, str(cursor)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=SCHEDULER_ENV,
    ) as child:
        try:
            assert wait_line(child) == "ready"
            line = wait_line(child)
            assert line.startswith(f"{point}:"), f"unexpected child output {line!r}"
            if while_stopped:
                while_stopped()
        finally:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=5)
        assert child.returncode == -9
    with closing(LocalQueue(directory / "queue.sqlite3")) as queue:
        visible = queue.db.execute("SELECT max(available) FROM messages").fetchone()[0]
    if visible is not None:
        time.sleep(max(0, visible - time.time()) + 0.02)


def verify_success(store, run_id, *, attempts=6, tools=5, fixture="unsafe"):
    status = store.status(run_id)
    assert status["reason"] == "completed"
    assert status["status"] == "SUCCEEDED"
    assert status["effect_count"] == 1
    assert status["model_attempts"] == attempts
    assert status["tool_attempts"] == tools
    assert status["cursor"] == 12
    assert status["reserved_attempts"] == 0
    assert status["generation"] == 1
    assert status["known_usage"] is None
    assert status["reserved_output_units"] == attempts * 1024
    report = json.loads(Artifacts(store.directory / "artifacts").get(status["report"]))
    expected = (
        [
            {"rule_id": "SSH_OPEN_WORLD", "severity": "high", "evidence": "main.tf.json"},
            {
                "rule_id": "S3_PUBLIC_ACCESS_BLOCK_DISABLED",
                "severity": "high",
                "evidence": "main.tf.json",
            },
        ]
        if fixture == "unsafe"
        else []
    )
    assert report == {"fixture": fixture, "findings": expected}
    steps = store.steps(run_id)
    assert [step["cursor"] for step in steps] == list(range(12))
    assert len({step["id"] for step in steps}) == len(steps)
    assert steps[-1]["artifact"] == status["report"]
    assert (
        store.db.execute("SELECT COUNT(*) FROM effects WHERE run_id=?", (run_id,)).fetchone()[0]
        == 1
    )
    return status


@pytest.mark.integration
@pytest.mark.parametrize(
    ("point", "cursor", "attempts", "tools"),
    [
        ("after_model_response", 0, 7, 5),
        ("after_model_commit", 0, 6, 5),
        ("after_effect_commit", 1, 6, 5),
        ("after_tool_response", 3, 6, 6),
        ("after_tool_commit", 3, 6, 5),
        ("after_artifact_write", 11, 6, 5),
        ("after_terminal_commit", 11, 6, 5),
    ],
)
def test_sigkill_recovery(store, point, cursor, attempts, tools):
    directory = store.directory
    run_id, _ = submit(store, "unsafe", "trial", Settings())

    def inspect_boundary():
        status = store.status(run_id)
        if point != "after_terminal_commit":
            assert status["report"] is None
        if point == "after_effect_commit":
            assert status["effect_count"] == 1
            assert status["cursor"] == cursor
        if point == "after_model_commit":
            assert [step["kind"] for step in store.steps(run_id)] == ["MODEL"]
            assert status["tool_attempts"] == 0
        if point == "after_model_response":
            assert status["reserved_attempts"] == 1
            assert not store.steps(run_id)

    kill_at(directory, point, cursor, inspect_boundary)
    committed = store.steps(run_id)
    if point == "after_artifact_write":
        artifacts_before = set((directory / "artifacts").iterdir())
    if point == "after_model_response":
        with closing(LocalQueue(directory / "queue.sqlite3")) as queue:
            assert Reconciler(store, queue, Scheduling()).run()["failed"] == 0
        assert store.status(run_id)["reserved_attempts"] == 1
    result = run_worker(store)
    assert result == (None if point == "after_terminal_commit" else run_id)
    status = verify_success(store, run_id, attempts=attempts, tools=tools)
    assert status["ambiguous_attempts"] == int(point == "after_model_response")
    assert store.steps(run_id)[: len(committed)] == committed
    if point == "after_artifact_write":
        assert set((directory / "artifacts").iterdir()) == artifacts_before
    events = store.events(run_id, 0, 100)
    assert sum(event["kind"] == "tool_effect_committed" for event in events) == 1
    assert sum(event["kind"] == "completed" for event in events) == 1
    print(
        json.dumps(
            {
                "run_id": run_id,
                "injection": point,
                "injection_cursor": cursor,
                "process_exit": -9,
                "preserved_steps": len(committed),
                "status": status["status"],
                "reason": status["reason"],
                "model_attempts": status["model_attempts"],
                "tool_attempts": status["tool_attempts"],
                "ambiguous_attempts": status["ambiguous_attempts"],
                "effect_count": status["effect_count"],
                "report_digest": status["report"],
            }
        )
    )


@pytest.mark.integration
def test_idempotent_submission_and_safe_result(store):
    directory = store.directory
    args = ("submit", "--fixture", "safe", "--request-id", "same")
    first = command(directory, *args)
    assert first["created"]
    assert command(directory, *args) == {"run_id": first["run_id"], "created": False}
    conflict = command(
        directory, "submit", "--fixture", "unsafe", "--request-id", "same", expected=1
    )
    assert conflict["reason"] == "request_conflict"
    assert store.db.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
    assert command(directory, "worker", "--once")["id"] == first["run_id"]
    verify_success(store, first["run_id"], fixture="safe")
    assert command(directory, "report", first["run_id"])["findings"] == []
    first_page = command(directory, "events", first["run_id"], "--limit", "2")
    assert first_page + command(
        directory, "events", first["run_id"], "--after", str(first_page[-1]["id"])
    ) == store.events(first["run_id"], 0, 100)


@pytest.mark.integration
def test_active_worker_excludes_reconcile_and_second_worker(store):
    run_id, _ = submit(store, "safe", "lock", Settings())
    directory = store.directory

    def inspect():
        with closing(SQLite(directory)) as other:
            assert run_worker(other) is None
            assert other.status(run_id)["status"] == "RUNNING"

    kill_at(directory, "after_model_commit", 0, inspect)
    assert run_worker(store) == run_id
    verify_success(store, run_id, fixture="safe")


@pytest.mark.integration
@pytest.mark.parametrize(
    ("settings", "reason"),
    [
        (Settings(max_model_calls=1), "model_limit"),
        (Settings(max_retries=0), "worker_lost"),
    ],
)
def test_ambiguous_attempt_remains_reserved_against_budget(store, settings, reason):
    run_id, _ = submit(store, "safe", "budget", settings)
    kill_at(store.directory, "after_model_response", 0)
    assert run_worker(store) == run_id
    status = store.status(run_id)
    assert status["reason"] == reason
    assert status["id"] == run_id
    assert status["ambiguous_attempts"] == status["model_attempts"] == 1
    assert status["effect_count"] == 0
    assert status["report"] is None


@pytest.mark.parametrize(
    ("column", "value", "reason"),
    [
        ("version", 10, "incompatible_state"),
        ("digest", "unknown", "incompatible_workload"),
        ("deadline", 0, "deadline"),
    ],
)
def test_incompatible_or_expired_run(store, column, value, reason):
    run_id, _ = submit(store, "safe", "incompatible", Settings())
    store.db.execute(f"UPDATE runs SET {column}=? WHERE id=?", (value, run_id))
    assert run_worker(store) == run_id
    status = store.status(run_id)
    assert status["reason"] == reason
    assert status["model_attempts"] == 0
    assert status["report"] is None


def test_artifact_checks_and_exclusive_creation(tmp_path):
    artifacts = Artifacts(tmp_path)
    ref = artifacts.put(b"data")
    assert artifacts.put(b"data") == ref
    assert artifacts.get(ref) == b"data"
    with pytest.raises(ArtifactError, match="artifact_size"):
        artifacts.put(b"data", 3)
    with pytest.raises(ArtifactError, match="artifact_integrity"):
        artifacts.get(ref, 3)
    with pytest.raises(ArtifactError, match="artifact_digest"):
        artifacts.get("../outside")
    (tmp_path / ref).write_bytes(b"corrupt")
    with pytest.raises(ArtifactError, match="artifact_integrity"):
        artifacts.put(b"data")
    assert (tmp_path / ref).read_bytes() == b"corrupt"
    (tmp_path / ref).unlink()
    (tmp_path / ref).symlink_to(tmp_path / "missing")
    with pytest.raises(ArtifactError, match="artifact_unavailable"):
        artifacts.get(ref)


def test_corrupt_checkpoint_fails_before_additional_calls(store):
    run_id, _ = submit(store, "safe", "corrupt", Settings())
    kill_at(store.directory, "after_model_commit", 0)
    ref = store.steps(run_id)[0]["artifact"]
    (store.directory / "artifacts" / ref).write_bytes(b"corrupt")
    assert run_worker(store) == run_id
    status = store.status(run_id)
    assert status["reason"] == "artifact_integrity"
    assert status["model_attempts"] == 1
    assert status["tool_attempts"] == 0


def test_retry_failure_is_durable(store):
    class Timeout(DurableMock):
        async def complete(self, messages, tools, attempt_id, limits):
            raise ProviderTimeout

    run_id, _ = submit(store, "safe", "timeout", Settings(max_retries=1))
    run_worker(store, Timeout())
    status = store.status(run_id)
    assert status["reason"] == "provider_timeout"
    assert status["model_attempts"] == status["ambiguous_attempts"] == 2


def test_bad_final_report_cannot_create_authoritative_pointer(store):
    class InvalidFinal(DurableMock):
        async def complete(self, messages, tools, attempt_id, limits):
            return Final(report=Report(fixture="safe", findings=[]), usage=None)

    run_id, _ = submit(store, "unsafe", "false-report", Settings())
    run_worker(store, InvalidFinal())
    status = store.status(run_id)
    assert status["reason"] == "invalid_report"
    assert status["report"] is None


def test_effect_transaction_idempotency_and_conflict(store):
    run_id, _ = submit(store, "safe", "effect", Settings())
    lease = store.claim(run_id, 1, "test-owner", 30, 5).lease
    assert lease is not None
    with store.owned(lease):
        effect_id = f"{run_id}:0:TOOL"
        receipt = store.effect(run_id, 0, effect_id, "input")
        assert store.effect(run_id, 0, effect_id, "input") == receipt
        with pytest.raises(StateError, match="effect_conflict"):
            store.effect(run_id, 0, effect_id, "changed")
        assert store.status(run_id)["effect_count"] == receipt["value"] == 1
        store.finish(run_id, 0, "fixture_failure")
        with pytest.raises(StateError, match="ownership_lost"):
            store.effect(run_id, 0, effect_id, "input")


def test_explicit_transaction_rolls_back(store):
    run_id, _ = submit(store, "safe", "rollback", Settings())
    with pytest.raises(RuntimeError), store.transaction():
        store.event(run_id, "will_rollback")
        raise RuntimeError
    assert [event["kind"] for event in store.events(run_id, 0, 100)] == [
        "run_created",
        "dispatch_pending",
    ]


def test_status_missing_store_does_not_create_it(tmp_path):
    root = tmp_path / "missing"
    assert command(root, "status", "ffffffff-ffff-ffff-ffff-ffffffffffff", expected=1) == {
        "reason": "unknown_run",
    }
    assert not root.exists()


def test_environment_data_dir(tmp_path, monkeypatch):
    directory = tmp_path / "configured"
    monkeypatch.setenv("AGENTINFRA_DATA_DIR", str(directory))
    result = subprocess.run(
        [CLI, "submit", "--fixture", "safe", "--request-id", "env"],
        env=dict(os.environ),
        timeout=30,
        check=True,
        capture_output=True,
    )
    assert json.loads(result.stdout)["created"]
    assert (directory / "state.sqlite3").is_file()


@pytest.mark.integration
def test_tool_attempt_is_charged_after_process_loss(store):
    run_id, _ = submit(store, "safe", "tool-budget", Settings(max_tool_calls=2))
    kill_at(store.directory, "after_tool_response", 3)
    result = command(store.directory, "worker", "--once", expected=1)
    assert result["id"] == run_id
    assert result["reason"] == "tool_limit"
    assert result["tool_attempts"] == 2
    assert result["effect_count"] == 1
    assert result["report"] is None


def test_mock_response_usage_must_fit_reservation(store):
    from agentinfra.models import Usage

    class OverBudget(DurableMock):
        async def complete(self, messages, tools, attempt_id, limits):
            return Final(
                report=Report(fixture="safe", findings=[]),
                usage=Usage(input_tokens=1, output_tokens=limits.output_tokens + 1),
            )

    run_id, _ = submit(store, "safe", "oversized-usage", Settings())
    run_worker(store, OverBudget())
    status = store.status(run_id)
    assert status["reason"] == "token_limit"
    assert status["model_attempts"] == 1
    assert status["report"] is None
