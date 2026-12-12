from contextlib import closing
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from agentinfra.api import BODY_LIMIT, create_app
from agentinfra.config import Scheduling
from agentinfra.execution.engine import Worker
from agentinfra.execution.scheduler import Scheduler
from agentinfra.queue.sqlite import LocalQueue
from agentinfra.storage.artifacts import Artifacts
from agentinfra.storage.sqlite import SQLite

pytestmark = [pytest.mark.integration, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def client(tmp_path):
    async with AsyncClient(
        transport=ASGITransport(app=create_app(tmp_path)),
        base_url="http://127.0.0.1",
    ) as session:
        yield session


async def test_api_idempotency_status_events_and_verified_report(client, tmp_path):
    headers = {"Idempotency-Key": "local-request"}
    data = {"fixture": "unsafe"}
    created = await client.post("/runs", json=data, headers=headers)
    assert created.status_code == 201
    run_id = created.json()["run_id"]
    repeated = await client.post("/runs", json=data, headers=headers)
    assert repeated.status_code == 200 and repeated.json() == {"run_id": run_id, "created": False}
    assert (
        await client.post("/runs", json={"fixture": "safe"}, headers=headers)
    ).status_code == 409
    url = f"/runs/{run_id}"
    assert (await client.get(url)).json()["status"] == "QUEUED"
    assert (await client.get(f"{url}/report")).status_code == 409
    with (
        closing(SQLite(tmp_path)) as store,
        closing(LocalQueue(tmp_path / "queue.sqlite3")) as queue,
    ):
        scheduler = Scheduler(
            store,
            queue,
            Worker(store, Artifacts(tmp_path / "artifacts")),
            Scheduling(),
        )
        assert await scheduler.poll() == run_id
        digest = store.get(run_id)["report"]
    assert (await client.get(url)).json()["status"] == "SUCCEEDED"
    events = (await client.get(f"{url}/events?limit=1")).json()
    assert len(events) == 1 and events[0]["kind"] == "run_created"
    later = (await client.get(f"{url}/events?after={events[0]['id']}")).json()
    assert later[0]["kind"] == "dispatch_pending"
    report = await client.get(f"{url}/report")
    assert report.status_code == 200
    assert [finding["rule_id"] for finding in report.json()["findings"]] == [
        "SSH_OPEN_WORLD",
        "S3_PUBLIC_ACCESS_BLOCK_DISABLED",
    ]
    (tmp_path / "artifacts" / digest).write_bytes(b"corrupted")
    assert (await client.get(f"{url}/report")).status_code == 503


async def test_api_rejects_malformed_and_oversized_requests(client, tmp_path):
    run_id = uuid4()
    assert (await client.get(f"/runs/{run_id}")).status_code == 404
    assert (await client.get("/runs/bad-id")).status_code == 422
    assert (await client.get(f"/runs/{run_id}/events?limit=101")).status_code == 422
    assert (await client.get(f"/runs/{run_id}/events?after=-1")).status_code == 422
    assert (await client.post("/runs", json={"fixture": "safe"})).status_code == 422
    headers = {"Idempotency-Key": "body-test"}
    assert (
        await client.post("/runs", json={"fixture": "invalid"}, headers=headers)
    ).status_code == 422
    assert (
        await client.post("/runs", json={"fixture": "safe", "x": 1}, headers=headers)
    ).status_code == 422
    assert (
        await client.post("/runs", content=b" " * (BODY_LIMIT + 1), headers=headers)
    ).status_code == 413

    async def parts():
        yield b" " * BODY_LIMIT
        yield b" "

    assert (await client.post("/runs", content=parts(), headers=headers)).status_code == 413
    assert (await client.get("/", headers={"Host": "example.org"})).status_code == 400
    assert not (tmp_path / "state.sqlite3").exists()


async def test_lifecycle_routes_enforce_resume_key_and_terminal_conflicts(client):
    response = await client.post(
        "/runs",
        json={"fixture": "safe"},
        headers={"Idempotency-Key": "lifecycle"},
    )
    path = "/runs/" + response.json()["run_id"]
    assert (await client.post(path + "/pause")).status_code == 202
    assert (await client.post(path + "/pause")).status_code == 200
    assert (await client.post(path + "/resume")).status_code == 422
    headers = {"Idempotency-Key": "private-resume-key"}
    resume = await client.post(path + "/resume", headers=headers)
    assert resume.status_code == 202 and resume.json()["generation"] == 2
    retry = await client.post(path + "/resume", headers=headers)
    assert retry.status_code == 200 and retry.json()["generation"] == 2
    assert (await client.post(path + "/cancel", content=b"unexpected")).status_code == 422
    assert (await client.post(path + "/cancel")).status_code == 202
    assert (await client.post(path + "/pause")).status_code == 409
    assert (await client.post(f"/runs/{uuid4()}/cancel")).status_code == 404
    assert (await client.get(path)).json()["status"] == "CANCELED"
    events = await client.get(path + "/events")
    assert "private-resume-key" not in events.text
    assert [event["kind"] for event in events.json()] == [
        "run_created",
        "dispatch_pending",
        "paused",
        "resumed",
        "dispatch_pending",
        "canceled",
    ]
