import asyncio
import json
from contextlib import ExitStack, closing
from uuid import UUID, uuid4

import pytest

from agentinfra.aws.clients import AWSSettings
from agentinfra.aws.runtime import AWSReconciler, aws_artifacts, aws_queue, aws_state
from agentinfra.config import Scheduling, Settings
from agentinfra.execution.engine import DurableMock, Worker, replay_dead_letter, submit
from agentinfra.execution.scheduler import Scheduler
from agentinfra.models import Report
from agentinfra.queue.sqlite import LocalQueue, Message
from agentinfra.storage.artifacts import Artifacts
from agentinfra.storage.sqlite import SQLite, StateError
from tests.test_scheduling import await_status, process


@pytest.fixture(params=["sqlite", pytest.param("emulator", marks=pytest.mark.emulator)])
def backend(request, tmp_path):
    with ExitStack() as stack:
        remote = request.param == "emulator"
        if remote:
            settings = AWSSettings.from_env()
            assert settings.backend == "emulator"
            writer = stack.enter_context(aws_state(settings))
            operator = stack.enter_context(aws_state(settings))
            queue = stack.enter_context(aws_queue(settings, reconcile=True))
            artifacts = stack.enter_context(aws_artifacts(settings))
        else:
            writer = stack.enter_context(closing(SQLite(tmp_path)))
            operator = stack.enter_context(closing(SQLite(tmp_path)))
            queue = stack.enter_context(closing(LocalQueue(tmp_path / "queue.sqlite3")))
            artifacts = Artifacts(tmp_path / "artifacts")
        yield writer, operator, queue, artifacts, remote


def new(store, fixture="unsafe", config=None):
    return submit(store, fixture, str(uuid4()), config or Settings())[0]


def schedule(backend, provider=None, failpoint=None):
    state, _, queue, artifacts, remote = backend
    scheduling = Scheduling()
    if remote:
        recon = AWSReconciler(state, queue, scheduling)
        recon.run()
        # Emulated tests share the stack. A bounded pass can span a DynamoDB scan page.
        while recon.after:
            recon.run()
    return Scheduler(
        state,
        queue,
        Worker(state, artifacts, provider=provider, failpoint=failpoint),
        scheduling,
        reconcile_inline=not remote,
    )


@pytest.mark.integration
@pytest.mark.parametrize("cancel", [False, True])
def test_control_during_model_call(backend, cancel):
    store, operator, _, _, _ = backend
    run = new(store)

    async def scenario():
        started = asyncio.Event()
        release = asyncio.Event()

        class Slow(DurableMock):
            async def complete(self, messages, tools, attempt_id, limits):
                started.set()
                await release.wait()
                return await super().complete(messages, tools, attempt_id, limits)

        task = asyncio.create_task(schedule(backend, Slow()).poll())
        try:
            await asyncio.wait_for(started.wait(), 5)
            assert operator.control(run, "pause")["control_intent"] == "PAUSE"
            assert not operator.control(run, "pause")["changed"]
            if cancel:
                assert operator.control(run, "cancel")["control_intent"] == "CANCEL"
                with pytest.raises(StateError, match="lifecycle_conflict"):
                    operator.control(run, "pause")
            release.set()
            assert await asyncio.wait_for(task, 10) == run
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())
    stopped = store.status(run)
    assert stopped["status"] == ("CANCELED" if cancel else "PAUSED")
    assert stopped["cursor"] == stopped["model_attempts"] == 1
    assert stopped["effect_count"] == 0
    assert stopped["owner"] is None
    if cancel:
        with pytest.raises(StateError, match="lifecycle_conflict"):
            operator.control(run, "resume", "key")
    else:
        prefix = store.steps(run)
        first = operator.control(run, "resume", "key")
        duplicate = operator.control(run, "resume", "key")
        assert first["generation"] == duplicate["generation"] == 2
        assert first["changed"] and not duplicate["changed"]
        assert asyncio.run(schedule(backend).poll()) == run
        assert store.steps(run)[:1] == prefix
        status = store.status(run)
        assert status["status"] == "SUCCEEDED"
        assert status["model_attempts"] == 6 and status["effect_count"] == 1
        assert not operator.control(run, "resume", "key")["changed"]


@pytest.mark.integration
def test_queued_pause_twice_stale_delivery_and_cancel(backend):
    state, operator, queue, _, _ = backend
    run = new(state)
    queue.send(Message(run_id=UUID(run), generation=1))
    assert operator.control(run, "pause")["status"] == "PAUSED"
    assert asyncio.run(schedule(backend).poll()) is None
    assert state.status(run)["model_attempts"] == 0
    assert operator.control(run, "resume", "first")["generation"] == 2
    assert operator.control(run, "pause")["status"] == "PAUSED"
    assert operator.control(run, "resume", "second")["generation"] == 3
    assert operator.control(run, "resume", "first")["generation"] == 2
    assert state.status(run)["generation"] == 3
    assert operator.control(run, "cancel")["status"] == "CANCELED"
    assert not operator.control(run, "cancel")["changed"]
    assert asyncio.run(schedule(backend).poll()) is None
    assert state.status(run)["cursor"] == 0


@pytest.mark.integration
def test_pause_after_report_upload_preserves_pointer_transaction(backend):
    state, operator, _, artifacts, _ = backend
    run = new(state, "safe")

    def failpoint(name, cursor):
        if name == "after_artifact_write":
            operator.control(run, "pause")

    assert asyncio.run(schedule(backend, failpoint=failpoint).poll()) == run
    status = state.status(run)
    assert status["status"] == "PAUSED" and status["report"] is None
    assert status["cursor"] == 11 and status["effect_count"] == 1
    operator.control(run, "resume", "after-upload")
    assert asyncio.run(schedule(backend).poll()) == run
    status = state.status(run)
    assert status["status"] == "SUCCEEDED" and status["effect_count"] == 1
    assert status["model_attempts"] == 6
    assert Report.model_validate_json(artifacts.get(status["report"])).findings == []


@pytest.mark.integration
def test_persistent_budget_survives_pause_resume(backend):
    state, operator, _, _, _ = backend
    run = new(state, config=Settings(max_total_output_units=1024))

    def failpoint(name, cursor):
        if name == "after_model_commit" and cursor == 0:
            operator.control(run, "pause")

    assert asyncio.run(schedule(backend, failpoint=failpoint).poll()) == run
    assert state.status(run)["status"] == "PAUSED"
    operator.control(run, "resume", "budget-resume")
    assert asyncio.run(schedule(backend).poll()) == run
    status = state.status(run)
    assert status["status"] == "FAILED" and status["reason"] == "output_budget"
    assert status["model_attempts"] == 1
    assert status["reserved_output_units"] == 1024
    assert status["known_cost_usd"] == 0


@pytest.mark.integration
def test_control_after_owner_loss_charges_unresolved_attempt(backend):
    state, operator, _, _, _ = backend
    now = state.clock()
    state.clock = operator.clock = lambda: now
    run = new(state, config=Settings(max_total_input_units=65536))
    first = state.claim(run, 1, str(uuid4()), 2, 5).lease
    assert first
    with state.owned(first):
        state.reserve_model(run, 0, 12, 2, 65536, 1024)
        assert operator.control(run, "pause")["control_intent"] == "PAUSE"
        now += 2
        assert operator.claim(run, 1, str(uuid4()), 2, 5).outcome == "obsolete"
        with pytest.raises(StateError, match="ownership_lost"):
            state.effect(run, 0, "stale", "input")
    status = state.status(run)
    assert status["status"] == "PAUSED" and status["ambiguous_attempts"] == 1
    assert status["reserved_input_units"] == 65536
    operator.control(run, "resume", "after-loss")
    lease = state.claim(run, 2, str(uuid4()), 2, 5).lease
    assert lease
    with state.owned(lease):
        with pytest.raises(StateError, match="input_budget"):
            state.reserve_model(run, 0, 12, 2, 65536, 1024)
        state.finish(run, 0, "input_budget")


@pytest.mark.integration
def test_explicit_dlq_replay_is_bounded_and_terminal_run_immutable(backend):
    state, _, _, _, _ = backend
    run = new(state)
    with pytest.raises(StateError, match="replay_conflict"):
        replay_dead_letter(state, run)
    lease = state.claim(run, 1, str(uuid4()), 30, 5).lease
    assert lease
    with state.owned(lease):
        state.finish(run, 0, "delivery_exhausted")
    before = state.status(run)
    child, created = replay_dead_letter(state, run)
    assert created and child != run
    assert replay_dead_letter(state, run) == (child, False)
    assert state.status(run) == before
    assert state.status(child)["replay_of"] == run
    lease = state.claim(child, 1, str(uuid4()), 30, 5).lease
    assert lease
    with state.owned(lease):
        state.finish(child, 0, "delivery_exhausted")
    with pytest.raises(StateError, match="replay_conflict"):
        replay_dead_letter(state, child)


@pytest.mark.integration
def test_twenty_isolated_jobs_across_two_process_workers(tmp_path):
    with closing(SQLite(tmp_path)) as state:
        work = {new(state, fixture): fixture for fixture in ("safe", "unsafe") * 10}
        with process(tmp_path, mode="batch") as first, process(tmp_path, mode="batch") as second:
            for child in (first, second):
                child.stdin.write(b"poll\n")
                child.stdin.flush()
            for run_id in work:
                await_status(state, run_id, "SUCCEEDED")
        owners = set()
        artifacts = Artifacts(tmp_path / "artifacts")
        for run_id, fixture in work.items():
            status = state.status(run_id)
            events = state.events(run_id, 0, 100)
            lease_events = [event for event in events if event["kind"] == "lease_acquired"]
            assert len(lease_events) == 1
            owners.add(lease_events[0]["worker_id"])
            assert status["effect_count"] == 1 and status["cursor"] == 12
            assert sum(event["kind"] == "tool_effect_committed" for event in events) == 1
            report = Report.model_validate_json(artifacts.get(status["report"]))
            assert report.fixture == fixture
            assert {finding.rule_id for finding in report.findings} == (
                {"SSH_OPEN_WORLD", "S3_PUBLIC_ACCESS_BLOCK_DISABLED"}
                if fixture == "unsafe"
                else set()
            )
            print(
                json.dumps(
                    {
                        "run_id": run_id,
                        "fixture": fixture,
                        "worker": lease_events[0]["worker_id"],
                        "status": status["status"],
                        "effect_count": status["effect_count"],
                        "report_digest": status["report"],
                    }
                )
            )
        assert len(owners) == 2 and None not in owners


@pytest.mark.integration
def test_racing_resume_requests_create_one_dispatch(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    gate = Barrier(2)
    with closing(SQLite(tmp_path)) as store:
        run = new(store)
        store.control(run, "pause")

        def attempt(key):
            with closing(SQLite(tmp_path)) as operator:
                gate.wait(timeout=5)
                try:
                    return operator.control(run, "resume", key)["generation"]
                except StateError as error:
                    return str(error)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = set(pool.map(attempt, ("first", "second")))
        assert outcomes == {2, "lifecycle_conflict"}
        assert store.status(run)["generation"] == 2
        assert [row["generation"] for row in store.pending_dispatches(10)] == [2]


@pytest.mark.integration
@pytest.mark.parametrize("kind", ["malformed", "unsupported"])
def test_worker_rejects_bad_provider_output_without_logging_payload(tmp_path, kind):
    from agentinfra.models import Calls, ToolCall

    class Invalid(DurableMock):
        async def complete(self, messages, tools, attempt_id, limits):
            if kind == "malformed":
                return {"fixture-secret-payload": True}
            return Calls(
                usage=None,
                calls=[
                    ToolCall(
                        name="run_shell",
                        call_id="example",
                        arguments={"text": "fixture-secret-payload"},
                    ),
                ],
            )

    with (
        closing(SQLite(tmp_path)) as store,
        closing(LocalQueue(tmp_path / "queue.sqlite3")) as queue,
    ):
        artifacts = Artifacts(tmp_path / "artifacts")
        run = new(store)
        runtime = Scheduler(
            store, queue, Worker(store, artifacts, provider=Invalid()), Scheduling()
        )
        assert asyncio.run(runtime.poll()) == run
        status = store.status(run)
        assert status["reason"] == ("invalid_response" if kind == "malformed" else "invalid_tool")
        assert status["effect_count"] == 0
        assert "fixture-secret-payload" not in json.dumps(store.events(run, 0, 100))


@pytest.mark.integration
def test_pending_control_refuses_new_work(backend):
    state, operator, _, _, _ = backend
    run = new(state)
    lease = state.claim(run, 1, str(uuid4()), 10, 5).lease
    assert lease
    assert operator.control(run, "cancel")["control_intent"] == "CANCEL"
    with state.owned(lease):
        with pytest.raises(StateError, match="control_pending"):
            state.reserve_model(run, 0, 12, 2, 1024, 1024)
        with pytest.raises(StateError, match="control_pending"):
            state.reserve_tool(run, 0, 24)
        assert state.control_boundary(run, 0)
    status = state.status(run)
    assert status["status"] == "CANCELED"
    assert status["model_attempts"] == status["tool_attempts"] == 0
