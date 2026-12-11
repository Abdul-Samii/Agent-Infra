import json
from typing import Literal, Protocol
from uuid import UUID

import httpx
from pydantic import ValidationError

from agentinfra.models import (
    Calls,
    Final,
    Instruction,
    Limits,
    Message,
    Report,
    Response,
    ToolCall,
    ToolResult,
    ToolSchema,
    Usage,
)


class ProviderFailure(Exception):
    pass


class TransientFailure(ProviderFailure):
    pass


class ProviderTimeout(TransientFailure):
    pass


class InvalidResponse(Exception):
    pass


class Provider(Protocol):
    name: Literal["mock", "openai_mock"]

    async def complete(
        self,
        messages: tuple[Message, ...],
        tools: tuple[ToolSchema, ...],
        attempt_id: UUID,
        limits: Limits,
    ) -> Response: ...


class MockProvider:
    name: Literal["mock"] = "mock"

    async def complete(
        self,
        messages: tuple[Message, ...],
        tools: tuple[ToolSchema, ...],
        attempt_id: UUID,
        limits: Limits,
    ) -> Response:
        results = [message.data for message in messages if isinstance(message, ToolResult)]
        if len(results) >= 4:
            return Final(report=Report.model_validate(results[-1]), usage=None)
        names = ("list_files", "read_file", "check_config", "generate_report")
        args = {"path": "main.tf.json"} if len(results) == 1 else {}
        call = ToolCall(call_id=f"mock-{len(results)}", name=names[len(results)], arguments=args)
        return Calls(calls=[call], usage=None)


def response_input(message: Message) -> dict:
    if isinstance(message, Instruction):
        return message.model_dump()
    if isinstance(message, ToolCall):
        return {
            "type": "function_call",
            "call_id": message.call_id,
            "name": message.name,
            "arguments": json.dumps(message.arguments),
        }
    return {
        "type": "function_call_output",
        "call_id": message.call_id,
        "output": json.dumps(message.data),
    }


class OpenAIResponses:
    """M0 adapter with a mock-only transport. Live dispatch requires a later gate."""

    name: Literal["openai_mock"] = "openai_mock"

    def __init__(self, model_id: str, transport: httpx.MockTransport):
        if not model_id or not isinstance(transport, httpx.MockTransport):
            raise ValueError("M0 requires a configured model ID and mocked HTTP")
        self.model_id = model_id
        self.transport = transport

    async def complete(
        self,
        messages: tuple[Message, ...],
        tools: tuple[ToolSchema, ...],
        attempt_id: UUID,
        limits: Limits,
    ) -> Response:
        payload = {
            "model": self.model_id,
            "input": [response_input(message) for message in messages],
            "tools": [{"type": "function", "strict": True, **tool.model_dump()} for tool in tools],
            "parallel_tool_calls": False,
            "store": False,
            "max_output_tokens": limits.output_tokens,
            "text": {
                "format": {
                    "type": "json_schema",
                    "name": "audit_report",
                    "strict": True,
                    "schema": Report.model_json_schema(),
                }
            },
        }
        request = json.dumps(payload).encode()
        # The context budget is checked separately by the loop. This also caps schema overhead.
        if len(request) > limits.max_bytes:
            raise InvalidResponse
        try:
            async with httpx.AsyncClient(
                transport=self.transport,
                timeout=limits.seconds,
                trust_env=False,
            ) as client:
                async with client.stream(
                    "POST",
                    "https://api.openai.com/v1/responses",
                    content=request,
                    headers={
                        "Content-Type": "application/json",
                        "X-Client-Request-Id": str(attempt_id),
                    },
                ) as response:
                    if response.status_code in (408, 429) or response.status_code >= 500:
                        raise TransientFailure
                    if response.is_error or response.is_redirect:
                        raise ProviderFailure
                    request_id = response.headers.get("x-request-id")
                    body = bytearray()
                    async for chunk in response.aiter_bytes(chunk_size=4096):
                        if len(body) + len(chunk) > limits.max_bytes:
                            raise InvalidResponse
                        body.extend(chunk)
        except httpx.TimeoutException:
            raise ProviderTimeout from None
        except httpx.TransportError:
            raise TransientFailure from None
        try:
            return self._parse(json.loads(body), request_id)
        except (AttributeError, KeyError, TypeError, ValueError, ValidationError, RecursionError):
            raise InvalidResponse from None

    @staticmethod
    def _parse(body: dict, request_id: str | None) -> Response:
        if body["status"] != "completed":
            raise InvalidResponse
        raw_usage = body.get("usage")
        usage = (
            None
            if raw_usage is None
            else Usage(
                input_tokens=raw_usage["input_tokens"],
                output_tokens=raw_usage["output_tokens"],
            )
        )
        calls = []
        texts = []
        for item in body["output"]:
            if item["type"] == "function_call":
                calls.append(
                    ToolCall(
                        call_id=item["call_id"],
                        name=item["name"],
                        arguments=json.loads(item["arguments"]),
                    )
                )
            elif item["type"] == "message" and item["role"] == "assistant":
                for content in item["content"]:
                    if content["type"] != "output_text":
                        raise InvalidResponse
                    texts.append(content["text"])
            else:
                raise InvalidResponse
        if calls and not texts:
            return Calls(calls=calls, usage=usage, request_id=request_id)
        if not calls and len(texts) == 1:
            return Final(
                report=Report.model_validate_json(texts[0]),
                usage=usage,
                request_id=request_id,
            )
        raise InvalidResponse
