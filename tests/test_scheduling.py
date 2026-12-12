import asyncio
import json
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from uuid import UUID, uuid4

import pytest

from agentinfra.config import Scheduling, Settings
from agentinfra.execution.engine import DurableMock, Worker, submit
from agentinfra.execution.scheduler import Reconciler, Scheduler
from agentinfra.queue.sqlite import LocalQueue, Message
from agentinfra.storage.artifacts import Artifacts
from agentinfra.storage.sqlite import SCHEMA, SQLite, StateError
from tests.test_durable import CHILD, SCHEDULER_ENV, wait_line

pytestmark = pytest.mark.integration


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def local(tmp_path):
    clock = Clock()
    settings = Scheduling(
        lease_seconds=4,
        visibility_seconds=5,
        heartbeat_seconds=1,
        poll_seconds=0.05,
        repair_grace_seconds=0.1,
    )
    with (
        closing(SQLite(tmp_path, clock=clock)) as store,
        closing(LocalQueue(tmp_path / "queue.sqlite3", clock=clock)) as queue,
    ):
        yield store, queue, settings, clock


def new_run(store):
    return submit(store, "unsafe", str(uuid4()), Settings())[0]


def job(run_id, generation=1):
    return Message(run_id=UUID(run_id), generation=generation)


def create_scheduler(store, queue, settings, provider=None):
    worker = Worker(store, Artifacts(store.directory / "artifacts"), provider=provider)
    return Scheduler(store, queue, worker, settings)


def assert_completed(store, run_id, *, attempts=6):
    status = store.status(run_id)
    assert status["status"] == "SUCCEEDED", status
    assert status["model_attempts"] == attempts
    assert status["tool_attempts"] == 5
    assert status["effect_count"] == 1
    assert len(store.steps(run_id)) == status["cursor"] == 12
    artifacts = Artifacts(store.directory / "artifacts")
    report = json.loads(artifacts.get(status["report"]))
    assert [finding["rule_id"] for finding in report["findings"]] == [
        "SSH_OPEN_WORLD",
        "S3_PUBLIC_ACCESS_BLOCK_DISABLED",
    ]
    assert {finding["evidence"] for finding in report["findings"]} == {"main.tf.json"}
    return status


def test_receipt_tokens_delay_and_redrive(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    queue.send(job(run_id), delay=2)
    assert queue.receive(5, 2) is None
    clock.now += 2
    first = queue.receive(5, 2)
    assert first.count == 1
    assert queue.extend(first.receipt, 6)
    clock.now += 6
    assert not queue.acknowledge(first.receipt)
    assert not queue.extend(first.receipt, 5)
    assert not queue.defer(first.receipt, 1)
    second = queue.receive(5, 2)
    assert second.count == 2 and second.receipt != first.receipt
    assert queue.defer(second.receipt, 0)
    assert not queue.acknowledge(second.receipt)
    assert queue.receive(5, 2) is None
    assert queue.dead_letters(10)[0].reason == "delivery_exhausted"


def test_outbox_recovers_before_send_and_after_lost_ack(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    assert store.dispatch_status(run_id, 1) == "PENDING"
    assert not queue.has_live(run_id, 1)

    class LostAck(Exception):
        pass

    def lose_ack():
        raise LostAck

    with pytest.raises(LostAck):
        Reconciler(store, queue, settings, after_send=lose_ack).run()
    assert queue.has_live(run_id, 1)
    assert store.dispatch_status(run_id, 1) == "PENDING"
    assert Reconciler(store, queue, settings).run()["sent"] == 0
    clock.now += 1
    assert Reconciler(store, queue, settings).run()["sent"] == 1
    assert queue.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 2
    scheduler = create_scheduler(store, queue, settings)
    assert asyncio.run(scheduler.poll()) == run_id
    before = assert_completed(store, run_id)
    assert asyncio.run(scheduler.poll()) is None
    assert store.status(run_id) == before
    assert not queue.has_live(run_id, 1)


def test_failed_send_is_repaired_and_attempts_are_bounded(local, monkeypatch):
    store, queue, settings, clock = local
    settings = settings.model_copy(update={"max_dispatch_attempts": 2})
    affected = new_run(store)

    def unavailable(*args, **kwargs):
        raise sqlite3.OperationalError("test transport error")

    with monkeypatch.context() as patch:
        patch.setattr(queue, "send", unavailable)
        reconciler = Reconciler(store, queue, settings)
        assert reconciler.run()["send_errors"] == 1
        assert reconciler.run()["send_errors"] == 0
    clock.now += 1
    assert Reconciler(store, queue, settings).run()["sent"] == 1
    assert asyncio.run(create_scheduler(store, queue, settings).poll()) == affected
    assert_completed(store, affected)

    exhausted = new_run(store)
    monkeypatch.setattr(queue, "send", unavailable)
    reconciler = Reconciler(store, queue, settings)
    for _ in range(2):
        assert reconciler.run()["send_errors"] == 1
        clock.now += 1
    assert reconciler.run()["failed"] == 1
    assert store.status(exhausted)["reason"] == "dispatch_exhausted"
    assert reconciler.run()["send_errors"] == 0


def test_lost_final_dispatch_ack_adopts_existing_delivery(local):
    store, queue, settings, clock = local
    settings = settings.model_copy(update={"max_dispatch_attempts": 1})
    run_id = new_run(store)
    assert store.reserve_dispatch(run_id, 1, 1, 0.1)
    queue.send(job(run_id))
    clock.now += 1
    counts = Reconciler(store, queue, settings).run()
    assert counts["sent"] == 1
    assert counts["failed"] == 0
    assert asyncio.run(create_scheduler(store, queue, settings).poll()) == run_id


def test_stale_generation_and_active_owner_deliveries(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    queue.send(job(run_id, generation=2))
    queue.send(job(run_id))
    assert Reconciler(store, queue, settings).run()["sent"] == 1
    first = store.claim(run_id, 1, str(uuid4()), 4, 5).lease
    assert first is not None
    scheduler = create_scheduler(store, queue, settings)
    assert asyncio.run(scheduler.poll()) is None
    assert not queue.has_live(run_id, 2)
    assert asyncio.run(scheduler.poll()) is None
    assert queue.has_live(run_id, 1)
    assert store.get(run_id)["cursor"] == 0
    assert store.get(run_id)["fence"] == 1
    clock.now += 4
    assert asyncio.run(scheduler.poll()) == run_id
    assert assert_completed(store, run_id)["fence"] == 2


def test_exact_expiry_disallows_old_model_effect_and_terminal_mutations(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    first = store.claim(run_id, 1, str(uuid4()), 4, 5).lease
    assert first is not None
    clock.now += 3.9
    with store.owned(first):
        attempt, _ = store.reserve_model(run_id, 0, 12, 2, 1024, 10)
    clock.now = 104
    assert not store.renew(first, 4)
    with closing(SQLite(store.directory, clock=clock)) as competing:
        second = competing.claim(run_id, 1, str(uuid4()), 4, 5).lease
        assert second.fence == first.fence + 1
        with store.owned(first):
            for operation in (
                lambda: store.commit_step(
                    run_id, 0, "MODEL", "input", "artifact", 0, attempt_id=attempt
                ),
                lambda: store.effect(run_id, 0, f"{run_id}:0:TOOL", "input"),
                lambda: store.finish(run_id, 0, "bad"),
            ):
                with pytest.raises(StateError, match="ownership_lost"):
                    operation()
        assert competing.status(run_id)["ambiguous_attempts"] == 1
        assert competing.status(run_id)["effect_count"] == 0
        with competing.owned(second):
            competing.finish(run_id, 0, "test_terminal")
    with store.owned(first), pytest.raises(StateError, match="ownership_lost"):
        store.finish(run_id, 0, "overwrite_terminal")
    assert store.get(run_id)["reason"] == "test_terminal"


def test_poison_message_and_unknown_run_redrive(local):
    store, queue, settings, clock = local
    scheduler = create_scheduler(store, queue, settings.model_copy(update={"max_receives": 2}))
    queue._send('{"invalid":true}')
    missing = str(uuid4())
    queue.send(job(missing))
    assert asyncio.run(scheduler.poll()) is None
    assert asyncio.run(scheduler.poll()) is None
    assert asyncio.run(scheduler.poll()) is None
    clock.now += 5
    assert asyncio.run(scheduler.poll()) is None
    clock.now += 5
    assert asyncio.run(scheduler.poll()) is None
    rows = queue.db.execute("SELECT dead_reason,inspected FROM messages ORDER BY id").fetchall()
    assert [tuple(row) for row in rows] == [("invalid_message", 1), ("delivery_exhausted", 1)]


def test_dlq_waits_for_current_owner_then_marks_failed(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    reconciler = Reconciler(store, queue, settings)
    reconciler.run()
    assert store.claim(run_id, 1, str(uuid4()), 4, 5).lease
    assert queue.receive(1, 1)
    clock.now += 1
    assert queue.receive(1, 1) is None
    assert reconciler.run()["failed"] == 0
    assert store.get(run_id)["status"] == "RUNNING"
    clock.now += 3
    assert reconciler.run()["failed"] == 1
    assert store.get(run_id)["reason"] == "delivery_exhausted"


def test_dlq_duplicate_cannot_fail_a_run_with_live_delivery(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    reconciler = Reconciler(store, queue, settings)
    reconciler.run()
    assert queue.receive(1, 1)
    queue.send(job(run_id), delay=2)
    clock.now += 1
    assert queue.receive(1, 1) is None
    assert reconciler.run()["failed"] == 0
    assert store.get(run_id)["status"] == "QUEUED"
    clock.now += 1
    assert asyncio.run(create_scheduler(store, queue, settings).poll()) == run_id
    assert_completed(store, run_id)


def test_stranded_expired_run_with_missing_delivery_fails(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    reconciler = Reconciler(store, queue, settings)
    reconciler.run()
    receipt = queue.receive(5, 8).receipt
    assert store.claim(run_id, 1, str(uuid4()), 4, 5).lease
    assert queue.acknowledge(receipt)  # Test-only lost delivery.
    clock.now += 4
    assert reconciler.run()["failed"] == 0
    clock.now += 1
    assert reconciler.run()["failed"] == 1
    assert store.get(run_id)["reason"] == "delivery_missing"


def test_takeover_limit_is_persistent(local):
    store, queue, settings, clock = local
    run_id = new_run(store)
    owner = str(uuid4())
    assert store.claim(run_id, 1, owner, 4, 1).lease.fence == 1
    clock.now += 4
    assert store.claim(run_id, 1, owner, 4, 1).lease.fence == 2
    clock.now += 4
    assert store.claim(run_id, 1, owner, 4, 1).outcome == "failed"
    assert store.get(run_id)["reason"] == "takeover_limit"


def test_heartbeat_during_model_call_and_independent_visibility(local, monkeypatch):
    store, queue, settings, clock = local
    settings = settings.model_copy(update={"heartbeat_seconds": 0.01})
    run_id = new_run(store)

    class Slow(DurableMock):
        async def complete(self, messages, tools, attempt_id, limits):
            await asyncio.sleep(0.035)
            return await super().complete(messages, tools, attempt_id, limits)

    def expire_visibility(*args):
        return False

    monkeypatch.setattr(queue, "extend", expire_visibility)
    assert asyncio.run(create_scheduler(store, queue, settings, Slow()).poll()) == run_id
    assert_completed(store, run_id)
    kinds = [event["kind"] for event in store.events(run_id, 0, 100)]
    assert kinds.index("lease_renewed") < kinds.index("step_committed")
    assert "visibility_lost" in kinds


def test_heartbeat_error_revokes_commits_before_lease_expiry(local, monkeypatch):
    store, queue, settings, clock = local
    settings = settings.model_copy(update={"heartbeat_seconds": 0.01})
    run_id = new_run(store)

    class Slow(DurableMock):
        async def complete(self, messages, tools, attempt_id, limits):
            await asyncio.sleep(0.035)
            return await super().complete(messages, tools, attempt_id, limits)

    def renewal_error(*args):
        raise sqlite3.OperationalError("test renewal failure")

    with monkeypatch.context() as patch:
        patch.setattr(store, "renew", renewal_error)
        assert asyncio.run(create_scheduler(store, queue, settings, Slow()).poll()) == run_id
    assert not store.steps(run_id)
    assert store.status(run_id)["reserved_attempts"] == 1
    clock.now += 5
    assert asyncio.run(create_scheduler(store, queue, settings).poll()) == run_id
    assert assert_completed(store, run_id, attempts=7)["ambiguous_attempts"] == 1


def test_m1_database_is_migrated_without_changing_request_identity(tmp_path):
    run_id = str(uuid4())
    with closing(sqlite3.connect(tmp_path / "state.sqlite3")) as legacy:
        legacy.executescript(SCHEMA)
        legacy.execute(
            """INSERT INTO runs(id,version,fixture,digest,config,provider,model,status,
                   created_at,deadline) VALUES (?,1,'unsafe','fixture-hash','{}','mock',
                   'fixture-v1','RUNNING','synthetic',?)""",
            (run_id, time.time() + 120),
        )
        legacy.execute("INSERT INTO requests VALUES ('key','input',?)", (run_id,))
        legacy.execute("INSERT INTO dispatch(run_id,generation) VALUES (?,1)", (run_id,))
        legacy.commit()
    with closing(SQLite(tmp_path)) as store:
        assert store.submit("key", "input", "unsafe", "fixture-hash", "{}", 120) == (run_id, False)
        assert store.get(run_id)["cursor"] == 0
        assert store.get(run_id)["fence"] == 0
        assert store.pending_dispatches(1)[0]["run_id"] == run_id
        assert store.claim(run_id, 1, str(uuid4()), 4, 5).lease


@contextmanager
def process(directory, point="-", cursor=-1, mode="poll"):
    with subprocess.Popen(
        [sys.executable, CHILD, directory, point, str(cursor), mode],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=SCHEDULER_ENV,
    ) as child:
        try:
            assert wait_line(child) == "ready"
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    child.kill()
            child.communicate(timeout=5)


def await_status(store, run_id, status):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        row = store.get(run_id)
        if row["status"] == status:
            return row
        time.sleep(0.025)
    pytest.fail(f"{run_id} did not reach {status}; last state was {row['status']}")


@pytest.mark.parametrize("trial", range(10))
def test_automatic_second_worker_takeover(tmp_path, trial):
    point, cursor = [
        ("after_model_commit", 0),
        ("after_effect_commit", 1),
        ("after_tool_commit", 3),
        ("after_model_response", 0),
    ][trial % 4]
    with closing(SQLite(tmp_path)) as store:
        run_id = new_run(store)
        with (
            process(tmp_path, mode="standby") as second,
            process(
                tmp_path,
                point,
                cursor,
                mode="kill",
            ) as first,
        ):
            assert wait_line(first) == f"{point}:{cursor}"
            prefix = store.steps(run_id)
            before = store.get(run_id)
            assert before["fence"] == 1
            assert first.poll() is None and second.poll() is None
            second.stdin.write(b"poll\n")
            second.stdin.flush()
            first.kill()
            assert first.wait(timeout=5) == -9
            await_status(store, run_id, "SUCCEEDED")
            expected = 7 if point == "after_model_response" else 6
            result = assert_completed(store, run_id, attempts=expected)
            assert result["fence"] == 2
            assert store.steps(run_id)[: len(prefix)] == prefix
            assert result["ambiguous_attempts"] == expected - 6
            print(
                json.dumps(
                    {
                        "trial": trial,
                        "run_id": run_id,
                        "injection": point,
                        "cursor": cursor,
                        "process_exit": -9,
                        "first_fence": before["fence"],
                        "final_fence": result["fence"],
                        "status": result["status"],
                        "effect_count": result["effect_count"],
                        "preserved_steps": len(prefix),
                        "model_attempts": result["model_attempts"],
                        "ambiguous_attempts": result["ambiguous_attempts"],
                        "report_digest": result["report"],
                    }
                )
            )


def test_old_process_actually_attempts_stale_write_after_takeover(tmp_path):
    with closing(SQLite(tmp_path)) as store:
        run_id = new_run(store)
        with process(tmp_path, "after_model_response", 0, mode="release") as first:
            assert wait_line(first) == "after_model_response:0"
            with process(tmp_path):
                await_status(store, run_id, "SUCCEEDED")
            before = store.status(run_id)
            first.stdin.write(b"continue\n")
            first.stdin.flush()
            assert wait_line(first) == "stale_commit_rejected"
            assert first.wait(timeout=5) == 0
            assert store.status(run_id) == before
            assert_completed(store, run_id, attempts=7)


def test_sigterm_releases_at_committed_boundary(tmp_path):
    with closing(SQLite(tmp_path)) as store:
        run_id = new_run(store)
        with process(tmp_path, mode="graceful") as child:
            assert wait_line(child) == "provider_started"
            child.terminate()
            assert child.wait(timeout=5) == 0
        row = store.get(run_id)
        assert row["status"] == "QUEUED"
        assert row["cursor"] == 1
        assert row["owner"] is None
        with process(tmp_path):
            await_status(store, run_id, "SUCCEEDED")
        assert_completed(store, run_id)


def test_two_connections_race_for_one_lease(local):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    store, _, _, clock = local
    run_id = new_run(store)
    gate = Barrier(2)

    def contender():
        with closing(SQLite(store.directory, clock=clock)) as contender_store:
            gate.wait(timeout=10)
            return contender_store.claim(run_id, 1, str(uuid4()), 4, 5)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(contender) for _ in range(2)]
        results = [future.result(timeout=15) for future in futures]
    assert sorted(result.outcome for result in results) == ["acquired", "busy"]
    assert store.status(run_id)["fence"] == 1
