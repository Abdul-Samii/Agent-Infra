import json
import os
import subprocess
import sys
import time
from http.client import RemoteDisconnected
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

from agentinfra.aws.clients import AWSSettings
from agentinfra.aws.runtime import aws_artifacts, aws_state
from agentinfra.execution.engine import digest
from agentinfra.models import Report


def verify(project: str, boundary: str) -> None:
    if boundary not in ("after_effect_commit", "after_artifact_write"):
        raise ValueError("unexpected recovery boundary")
    model_attempts = 1 if boundary == "after_effect_commit" else 6
    pre_cursor = 1 if boundary == "after_effect_commit" else 11
    fixture = "unsafe" if boundary == "after_effect_commit" else "safe"
    command = ["docker", "compose", "--project-name", project, "--profile", "fault-test"]
    api = f"http://127.0.0.1:{os.environ['AGENTINFRA_PORT']}"
    settings = AWSSettings.from_env()
    if settings.backend != "emulator" or not project.startswith("agentinfra-m3a-test-"):
        raise ValueError("isolated emulator test project required")
    opener = build_opener(ProxyHandler({}))

    def compose(*args: str) -> str:
        result = subprocess.run(command + list(args), capture_output=True, check=True, timeout=30)
        return result.stdout.decode().strip()

    def request(path: str, *, data: bytes | None = None, headers: dict | None = None) -> dict:
        with opener.open(
            Request(api + path, data=data, headers=headers or {}),
            timeout=5,
        ) as response:
            return json.load(response)

    def eventually(check, timeout: int = 45):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                result = check()
                if result:
                    return result
            except HTTPError as error:
                if error.code not in (502, 503):
                    raise
            except (URLError, TimeoutError, RemoteDisconnected):
                pass
            time.sleep(0.25)
        raise TimeoutError("local recovery check timed out")

    emulator_id = compose("ps", "-q", "emulator")
    assert emulator_id
    key = str(uuid4())
    run_id = eventually(
        lambda: request(
            "/runs",
            data=json.dumps({"fixture": fixture}).encode(),
            headers={"Idempotency-Key": key, "Content-Type": "application/json"},
        )
    )["run_id"]
    path = f"/runs/{run_id}"
    with aws_state(settings) as state:

        def at_boundary():
            row = state.status(run_id)
            return row if row["effect_count"] == 1 and row["cursor"] == pre_cursor else None

        before = eventually(at_boundary)
        prefix = state.steps(run_id)
        assert before["fence"] == 1 and before["model_attempts"] == model_attempts
        assert len(prefix) == pre_cursor and prefix[0]["kind"] == "MODEL"
        eventually(lambda: f"{boundary}:{pre_cursor}" in compose("logs", "fault-worker"))
        expected_digest = None
        if boundary == "after_artifact_write":
            body = Report(fixture="safe", findings=[]).model_dump_json().encode()
            expected_digest = digest(body)
            with aws_artifacts(settings) as artifacts:
                assert artifacts.get(expected_digest) == body
            assert before["report"] is None
        compose("kill", "-s", "SIGKILL", "fault-worker")
        compose("up", "-d", "--no-deps", "worker-a", "worker-b")

        def succeeded():
            row = state.status(run_id)
            if row["status"] == "FAILED":
                raise AssertionError(row)
            return row if row["status"] == "SUCCEEDED" else None

        after = eventually(succeeded)
        steps = state.steps(run_id)
        assert after["fence"] == 2 and after["model_attempts"] == 6
        assert after["tool_attempts"] == 5 and after["effect_count"] == 1
        assert steps[: len(prefix)] == prefix
        assert [step["cursor"] for step in steps] == list(range(12))
        assert after["report"] == steps[-1]["artifact"]
        if expected_digest is not None:
            assert after["report"] == expected_digest
        assert compose("ps", "-q", "emulator") == emulator_id

    report = request(path + "/report")
    assert report["fixture"] == fixture
    if fixture == "unsafe":
        assert [row["rule_id"] for row in report["findings"]] == [
            "SSH_OPEN_WORLD",
            "S3_PUBLIC_ACCESS_BLOCK_DISABLED",
        ]
        assert {row["evidence"] for row in report["findings"]} == {"main.tf.json"}
    else:
        assert report["findings"] == []
    workers = [compose("ps", "-q", service) for service in ("worker-a", "worker-b")]
    assert all(workers) and workers[0] != workers[1]
    print(
        json.dumps(
            {
                "run_id": run_id,
                "emulator_id": emulator_id,
                "replacement_workers": workers,
                "failure": f"SIGKILL {boundary}",
                "fences": [1, 2],
                "preserved_steps": len(prefix),
                "committed_steps": len(steps),
                "model_attempts": after["model_attempts"],
                "tool_attempts": after["tool_attempts"],
                "effect_count": after["effect_count"],
                "report_digest": after["report"],
                "report": report,
            }
        )
    )


if __name__ == "__main__":
    verify(sys.argv[1], sys.argv[2])
