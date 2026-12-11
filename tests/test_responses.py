import asyncio
import json

import httpx
import pytest

from agentinfra.agent.loop import run_audit
from agentinfra.agent.providers import OpenAIResponses
from agentinfra.config import Settings
from agentinfra.tools.registry import Registry


def run(handler, **overrides):
    settings = Settings(model_id="synthetic-model", **overrides)
    provider = OpenAIResponses(settings.model_id, httpx.MockTransport(handler))
    return asyncio.run(run_audit(Registry("safe", settings.max_bytes), provider, settings))


def response(*items, usage=None):
    return httpx.Response(
        200,
        json={
            "status": "completed",
            "output": list(items),
            "usage": usage,
        },
        headers={"x-request-id": "req_synthetic"},
    )


CALL = {
    "type": "function_call",
    "name": "list_files",
    "call_id": "call_1",
    "arguments": "{}",
}
FINAL = {
    "type": "message",
    "role": "assistant",
    "content": [
        {"type": "output_text", "text": '{"fixture":"safe","findings":[]}'},
    ],
}


def test_http_request_and_continuation():
    requests = []

    def handler(request):
        assert request.url == "https://api.openai.com/v1/responses"
        assert request.method == "POST"
        assert "authorization" not in request.headers
        requests.append(request)
        payload = json.loads(request.content)
        assert payload["model"] == "synthetic-model"
        assert payload["max_output_tokens"] == 1024
        assert payload["parallel_tool_calls"] is False
        assert payload["store"] is False
        assert len(payload["tools"]) == 4
        assert all(tool["strict"] for tool in payload["tools"])
        assert payload["text"]["format"]["strict"] is True
        if len(requests) == 1:
            return response(CALL, usage={"input_tokens": 10, "output_tokens": 2})
        call, result = payload["input"][-2:]
        assert call == CALL
        assert result["type"] == "function_call_output"
        assert result["call_id"] == CALL["call_id"]
        assert json.loads(result["output"]) == ["main.tf.json"]
        return response(FINAL, usage={"input_tokens": 15, "output_tokens": 4})

    record = run(handler)
    assert record.reason == "completed"
    assert record.provider == "openai_mock"
    assert record.known_usage.model_dump() == {"input_tokens": 25, "output_tokens": 6}
    assert record.unknown_usage_attempts == 0
    assert len({request.headers["x-client-request-id"] for request in requests}) == 2


def test_http_429_retry_then_unknown_usage():
    status = iter([429, 429, 200])

    def handler(request):
        code = next(status)
        return response(FINAL) if code == 200 else httpx.Response(code)

    record = run(handler)
    assert record.reason == "completed"
    assert record.model_attempts == record.unknown_usage_attempts == 3
    assert record.known_usage is None


@pytest.mark.parametrize(
    ("http_response", "reason"),
    [
        (response(CALL, FINAL), "invalid_response"),
        (response({**CALL, "arguments": "{"}), "invalid_response"),
        (response({**CALL, "call_id": "bad id"}), "invalid_response"),
        (response({"type": "reasoning"}), "invalid_response"),
        (response(FINAL, usage={"input_tokens": -1, "output_tokens": 1}), "invalid_response"),
        (httpx.Response(200, json={"status": "incomplete", "output": []}), "invalid_response"),
        (httpx.Response(200, content=b"x" * 65537), "invalid_response"),
        (httpx.Response(401), "provider_failure"),
    ],
)
def test_bad_http_response(http_response, reason):
    record = run(lambda request: http_response)
    assert record.reason == reason
    assert record.model_attempts == 1
    assert record.tool_attempts == 0
    assert record.report is None


def test_transport_timeout():
    def handler(request):
        raise httpx.ReadTimeout("synthetic", request=request)

    record = run(handler, max_retries=1)
    assert record.reason == "provider_timeout"
    assert record.model_attempts == record.unknown_usage_attempts == 2


def test_adapter_disallows_live_transport():
    with pytest.raises(ValueError):
        OpenAIResponses("synthetic-model", httpx.AsyncHTTPTransport())
