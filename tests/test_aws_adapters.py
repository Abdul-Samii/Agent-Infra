import asyncio
import hashlib
import json
import time
from contextlib import ExitStack, closing
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from agentinfra.aws.clients import EMULATOR_ACCESS_KEY, AWSSettings
from agentinfra.aws.runtime import AWSReconciler, aws_artifacts, aws_queue, aws_state
from agentinfra.config import Scheduling, Settings
from agentinfra.execution.engine import Worker, submit
from agentinfra.execution.scheduler import Scheduler
from agentinfra.queue.sqlite import Message
from agentinfra.storage.artifacts import ArtifactError
from agentinfra.storage.sqlite import StateError


@pytest.mark.parametrize(
    "endpoint", ["https://sqs.us-east-1.amazonaws.com:443", "http://emulator:9297/x"]
)
def test_endpoint_rejects_external_hosts_or_paths(endpoint):
    with pytest.raises(ValidationError):
        AWSSettings(
            backend="emulator",
            dynamodb_endpoint=endpoint,
            sqs_endpoint=endpoint,
            s3_endpoint=endpoint,
        )


def test_local_aws_mode_requires_all_endpoints():
    with pytest.raises(ValidationError):
        AWSSettings(backend="emulator", dynamodb_endpoint="http://localhost:9297")


def test_emulator_uses_only_fixed_credentials(monkeypatch):
    monkeypatch.setenv("AWS_PROFILE", "nonexistent-profile")
    monkeypatch.setenv("AWS_ENDPOINT_URL", "https://sqs.us-east-1.amazonaws.com")
    # Passing a profile through Boto3's default chain would fail even before a request.
    settings = AWSSettings(
        backend="emulator",
        dynamodb_endpoint="http://127.0.0.1:9297",
        sqs_endpoint="http://127.0.0.1:9297",
        s3_endpoint="http://127.0.0.1:9297",
    )
    with aws_state(settings) as state:
        assert state.client.meta.endpoint_url == "http://127.0.0.1:9297"
        assert state.client._request_signer._credentials.access_key == EMULATOR_ACCESS_KEY


@pytest.fixture
def emulator():
    settings = AWSSettings.from_env()
    assert settings.backend == "emulator", "integration checks require explicit emulator mode"
    with ExitStack() as stack:
        state = stack.enter_context(aws_state(settings))
        artifacts = stack.enter_context(aws_artifacts(settings))
        yield settings, state, artifacts


@pytest.mark.emulator
def test_emulator_conditional_transaction_and_stale_owner(emulator):
    _, state, _ = emulator
    key = str(uuid4())
    run_id, created = submit(state, "unsafe", key, Settings())
    assert created and submit(state, "unsafe", key, Settings()) == (run_id, False)
    with pytest.raises(StateError, match="request_conflict"):
        submit(state, "safe", key, Settings())
    rejected = {"pk": state.pk(run_id), "sk": "PROBE#rollback"}
    meta = state.get(run_id)
    assert not state._write(state._put(rejected), state._put(meta, -1))
    assert state._read(state.pk(run_id), rejected["sk"]) is None
    clock = time.time()
    state.clock = lambda: clock
    first = state.claim(run_id, 1, str(uuid4()), 2, 5).lease
    assert first
    with state.owned(first):
        attempt, _ = state.reserve_model(run_id, 0, 12, 2, 1024, 1024)
    clock += 2
    assert not state.renew(first, 2)
    second = state.claim(run_id, 1, str(uuid4()), 2, 5).lease
    assert second and second.fence == first.fence + 1
    with state.owned(first):
        with pytest.raises(StateError, match="ownership_lost"):
            state.commit_step(run_id, 0, "MODEL", "input", "artifact", 0, attempt_id=attempt)
        with pytest.raises(StateError, match="ownership_lost"):
            state.effect(run_id, 0, "effect-probe", "input")
    with state.owned(second):
        receipt = state.effect(run_id, 0, "effect-probe", "input")
        assert state.effect(run_id, 0, "effect-probe", "input") == receipt
        state.finish(run_id, 0, "probe_done")
    status = state.status(run_id)
    assert status["ambiguous_attempts"] == status["effect_count"] == 1
    assert status["cursor"] == 0


@pytest.mark.emulator
def test_emulator_s3_conditional_create_and_verification(emulator):
    _, _, artifacts = emulator
    data = str(uuid4()).encode()
    digest = hashlib.sha256(data).hexdigest()
    assert artifacts.put(data) == digest
    assert artifacts.put(data) == digest
    assert artifacts.get(digest) == data
    other = b"corruption:" + uuid4().bytes
    other_digest = hashlib.sha256(other).hexdigest()
    artifacts.client.put_object(
        Bucket=artifacts.bucket,
        Key=f"artifacts/{other_digest}",
        Body=b"incorrect",
    )
    with pytest.raises(ArtifactError, match="artifact_integrity"):
        artifacts.put(other)
    with pytest.raises(ArtifactError, match="artifact_integrity"):
        artifacts.get(other_digest)


@pytest.mark.emulator
def test_emulator_sqs_receipts_visibility_and_duplicate_delivery(emulator):
    settings, state, artifacts = emulator
    key = str(uuid4())
    run_id, _ = submit(state, "unsafe", key, Settings())
    with aws_queue(settings, reconcile=True) as queue:
        assert state.reserve_dispatch(run_id, 1, 5, 0)
        queue.send(Message(run_id=UUID(run_id), generation=1))
        delivery = queue.receive(1, 8)
        assert delivery and delivery.count == 1
        assert queue.extend(delivery.receipt, 3)
        time.sleep(1.1)
        assert queue.receive(1, 8) is None
        assert queue.defer(delivery.receipt, 0)
        redelivery = queue.receive(1, 8)
        assert redelivery and redelivery.receipt != delivery.receipt and redelivery.count == 2
        assert queue.defer(redelivery.receipt, 0)
        assert state.get(run_id)["dispatch_status"] == "PENDING"
        assert AWSReconciler(state, queue, Scheduling()).run()["sent"] == 1
        scheduler = Scheduler(
            state,
            queue,
            Worker(state, artifacts),
            Scheduling(),
            reconcile_inline=False,
        )
        assert asyncio.run(scheduler.poll()) == run_id
        before = state.status(run_id)
        assert before["status"] == "SUCCEEDED", before
        assert before["effect_count"] == 1 and before["cursor"] == 12
        assert asyncio.run(scheduler.poll()) is None
        assert state.status(run_id) == before
        assert state.events(run_id, 0, 2)[1]["kind"] == "dispatch_pending"
        assert len(state.events(run_id, 2, 100)) >= 12
        assert artifacts.get(before["report"])


@pytest.mark.emulator
def test_emulator_native_poison_redrive(emulator):
    from agentinfra.aws.queue import SQSQueue

    settings, _, _ = emulator
    suffix = uuid4().hex[:8]
    source = f"agentinfra-redrive-{suffix}"
    destination = f"agentinfra-dead-{suffix}"
    with closing(settings.client("sqs")) as sqs:
        sqs.create_queue(QueueName=destination)
        dead = SQSQueue(sqs, destination)
        arn = sqs.get_queue_attributes(QueueUrl=dead.url, AttributeNames=["QueueArn"])[
            "Attributes"
        ]["QueueArn"]
        sqs.create_queue(
            QueueName=source,
            Attributes={
                "RedrivePolicy": json.dumps(
                    {
                        "deadLetterTargetArn": arn,
                        "maxReceiveCount": "2",
                    }
                )
            },
        )
        queue = SQSQueue(sqs, source, destination)
        sqs.send_message(QueueUrl=queue.url, MessageBody='{"poison":true}')
        for count in (1, 2):
            delivery = queue.receive(2, 2)
            assert delivery and delivery.count == count
            assert queue.defer(delivery.receipt, 0)
        assert queue.receive(2, 2) is None
        letter = queue.dead_letter()
        assert letter and letter.payload == '{"poison":true}'
