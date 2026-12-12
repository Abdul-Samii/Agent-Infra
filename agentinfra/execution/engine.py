import asyncio
import hashlib
import json
from collections.abc import Callable
from uuid import UUID

from pydantic import ValidationError

from agentinfra.agent.loop import RESPONSE, initial_messages, report_matches
from agentinfra.agent.providers import (
    InvalidResponse,
    MockProvider,
    Provider,
    ProviderTimeout,
    TransientFailure,
)
from agentinfra.config import Settings
from agentinfra.models import (
    Calls,
    Final,
    Fixture,
    Limits,
    Message,
    ToolCall,
    ToolResult,
    ToolSchema,
)
from agentinfra.storage.artifacts import ArtifactError
from agentinfra.storage.protocols import ArtifactStore, Record, StateStore
from agentinfra.storage.sqlite import VERSION, StateError
from agentinfra.tools.registry import TOOLS, Empty, Registry, ToolError

EFFECT_TOOL = "record_fixture_receipt"
EFFECT_CALL_ID = "fixture-receipt"
WORKLOAD = "fixture-v1"
SCHEMAS = tuple(
    ToolSchema(name=name, parameters=schema.model_json_schema())
    for name, schema in {**TOOLS, EFFECT_TOOL: Empty}.items()
)


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def workload_digest(registry: Registry) -> str:
    inputs = []
    total = 0
    for name in registry.list_files():
        data = registry.read(name).encode()
        total += len(data)
        if total > registry.max_bytes:
            raise ToolError
        inputs.append((name, digest(data)))
    return digest(canonical([WORKLOAD, registry.fixture, inputs]))


def submit(
    store: StateStore, fixture: Fixture, request_id: str, settings: Settings
) -> tuple[str, bool]:
    # The M0 Responses model setting is unused by this offline workload.
    config = settings.model_dump(exclude={"model_id"}, exclude_none=True)
    source = workload_digest(Registry(fixture, 65536))
    input_hash = digest(canonical([fixture, source, config, "mock", WORKLOAD]))
    return store.submit(
        digest(request_id.encode()),
        input_hash,
        fixture,
        source,
        canonical(config).decode(),
        settings.run_seconds,
    )


def replay_dead_letter(store: StateStore, run_id: str) -> tuple[str, bool]:
    row = store.get(run_id)
    if (
        row["status"] != "FAILED"
        or row["reason"] != "delivery_exhausted"
        or row.get("replay_of") is not None
        or row["version"] != VERSION
        or row["provider"] != "mock"
        or row["model"] != WORKLOAD
    ):
        raise StateError("replay_conflict")
    settings = Settings.model_validate_json(row["config"])
    return store.submit(
        digest(f"DLQ:{run_id}".encode()),
        digest(canonical([row["fixture"], row["digest"], row["config"], run_id])),
        row["fixture"],
        row["digest"],
        row["config"],
        settings.run_seconds,
        replay_of=run_id,
    )


class DurableMock(MockProvider):
    async def complete(
        self,
        messages: tuple[Message, ...],
        tools: tuple[ToolSchema, ...],
        attempt_id: UUID,
        limits: Limits,
    ) -> Calls | Final:
        if len(messages) == 2:
            return Calls(
                usage=None,
                calls=[
                    ToolCall(call_id=EFFECT_CALL_ID, name=EFFECT_TOOL, arguments={}),
                ],
            )
        audit_messages = tuple(
            message
            for message in messages
            if not isinstance(message, (ToolCall, ToolResult)) or message.call_id != EFFECT_CALL_ID
        )
        return await super().complete(audit_messages, tools, attempt_id, limits)


def checkpoint(
    store: StateStore,
    artifacts: ArtifactStore,
    run_id: str,
    fixture: Fixture,
    cursor: int,
    model_cursor: int | None,
    limit: int,
) -> tuple[list[Message], Calls | Final | None, set[str]]:
    messages = initial_messages(fixture)
    selected = None
    response = None
    tool_index = 0
    active_model = None
    ids: set[str] = set()
    steps = store.steps(run_id)
    if len(steps) != cursor:
        raise StateError("invalid_checkpoint")
    for position, step in enumerate(steps):
        if step["cursor"] != position:
            raise StateError("invalid_checkpoint")
        artifact = artifacts.get(step["artifact"], limit)
        if step["kind"] == "MODEL" and active_model is None:
            response = RESPONSE.validate_json(artifact)
            active_model = position
            tool_index = 0
            if isinstance(response, Calls):
                ids.update(call.call_id for call in response.calls)
        elif step["kind"] == "TOOL" and isinstance(response, Calls) and active_model is not None:
            tool_result = ToolResult.model_validate_json(artifact)
            call = response.calls[tool_index]
            if (
                call.call_id != tool_result.call_id
                or digest(canonical(call.model_dump())) != step["input_hash"]
            ):
                raise StateError("invalid_checkpoint")
            messages.extend((call, tool_result))
            tool_index += 1
            if tool_index == len(response.calls):
                active_model = None
        else:
            raise StateError("invalid_checkpoint")
    if model_cursor != active_model:
        raise StateError("invalid_checkpoint")
    if active_model is not None:
        selected = response
    return messages, selected, ids


class Worker:
    def __init__(
        self,
        store: StateStore,
        artifacts: ArtifactStore,
        *,
        provider: Provider | None = None,
        failpoint: Callable[[str, int], None] | None = None,
    ):
        self.store = store
        self.artifacts = artifacts
        self.provider = provider or DurableMock()
        if self.provider.name != "mock":
            raise ValueError("durable_mock_only")
        self.failpoint = failpoint

    def hit(self, name: str, cursor: int) -> None:
        if self.failpoint is not None:
            self.failpoint(name, cursor)

    async def execute(self, run_id: str, stop: asyncio.Event) -> None:
        try:
            await self.run(run_id, stop)
        except (ArtifactError, StateError) as error:
            if str(error) == "control_pending":
                self.store.control_boundary(run_id, self.store.get(run_id)["cursor"])
            elif str(error) != "ownership_lost":
                self.store.finish(run_id, self.store.get(run_id)["cursor"], str(error))
        except (ValidationError, OSError, ToolError, RecursionError):
            self.store.finish(run_id, self.store.get(run_id)["cursor"], "invalid_state")

    async def run(self, run_id: str, stop: asyncio.Event) -> None:
        row = self.store.get(run_id)
        if (
            row["version"] != VERSION
            or row["provider"] != "mock"
            or row["model"] != WORKLOAD
            or row["fixture"] not in ("safe", "unsafe")
        ):
            raise StateError("incompatible_state")
        settings = Settings.model_validate_json(row["config"])
        fixture = row["fixture"]
        try:
            current_digest = workload_digest(Registry(fixture, 65536))
        except (ToolError, ValueError, OSError):
            raise StateError("incompatible_workload") from None
        if current_digest != row["digest"]:
            raise StateError("incompatible_workload")
        registry = Registry(fixture, settings.max_bytes)
        clock = asyncio.get_running_loop().time
        deadline = clock() + max(0, row["deadline"] - self.store.clock())
        while True:
            await asyncio.sleep(0)
            if stop.is_set():
                return
            row = self.store.get(run_id)
            if row.get("control_intent", "NONE") != "NONE" and self.store.control_boundary(
                run_id,
                row["cursor"],
            ):
                return
            remaining = min(deadline - clock(), row["deadline"] - self.store.clock())
            if remaining <= 0:
                raise StateError("deadline")
            cursor = row["cursor"]
            model_cursor = row["pending_model"]
            if model_cursor is not None and not 0 <= model_cursor < cursor:
                raise StateError("invalid_checkpoint")
            messages, selected, ids = checkpoint(
                self.store,
                self.artifacts,
                run_id,
                fixture,
                cursor,
                model_cursor,
                settings.max_bytes,
            )
            if isinstance(selected, Final):
                self.finalize(run_id, cursor, selected, row, registry, settings)
                return
            if isinstance(selected, Calls):
                index = cursor - model_cursor - 1
                if index >= len(selected.calls):
                    raise StateError("invalid_checkpoint")
                self.tool(run_id, cursor, selected, index, model_cursor, registry, settings)
            else:
                await self.model(run_id, row, messages, ids, settings, remaining)

    async def model(
        self,
        run_id: str,
        row: Record,
        messages: list[Message],
        ids: set[str],
        settings: Settings,
        remaining: float,
    ) -> None:
        cursor = row["cursor"]
        context = canonical([message.model_dump() for message in messages])
        if len(context) > settings.max_bytes:
            raise StateError("byte_limit")
        attempt_id, ordinal = self.store.reserve_model(
            run_id,
            cursor,
            settings.max_model_calls,
            settings.max_retries,
            settings.max_bytes,
            settings.max_output_tokens,
        )
        remaining = min(remaining, row["deadline"] - self.store.clock())
        if remaining <= 0:
            self.store.set_attempt_failure(run_id, cursor, attempt_id, "deadline", False)
            raise StateError("deadline")
        limits = Limits(
            seconds=min(remaining, settings.provider_seconds),
            max_bytes=settings.max_bytes,
            output_tokens=settings.max_output_tokens,
            model_attempts_remaining=settings.max_model_calls - ordinal,
            tool_attempts_remaining=settings.max_tool_calls - row["tool_attempts"],
        )
        try:
            async with asyncio.timeout(limits.seconds):
                response = RESPONSE.validate_python(
                    await self.provider.complete(tuple(messages), SCHEMAS, UUID(attempt_id), limits)
                )
            encoded = RESPONSE.dump_json(response, warnings="error")
            if len(encoded) > settings.max_bytes:
                raise StateError("byte_limit")
            if response.usage and (
                response.usage.input_tokens > settings.max_bytes
                or response.usage.output_tokens > settings.max_output_tokens
            ):
                raise StateError("token_limit")
            if isinstance(response, Calls):
                proposed = {call.call_id for call in response.calls}
                if len(proposed) != len(response.calls) or ids.intersection(proposed):
                    raise StateError("invalid_response")
                if len(response.calls) > limits.tool_attempts_remaining:
                    raise StateError("tool_limit")
        except (TimeoutError, TransientFailure) as error:
            reason = (
                "provider_timeout"
                if isinstance(error, (TimeoutError, ProviderTimeout))
                else "provider_failure"
            )
            self.store.set_attempt_failure(run_id, cursor, attempt_id, reason, True)
            return
        except (InvalidResponse, ValidationError, TypeError, RecursionError, ValueError) as error:
            reason = str(error) if isinstance(error, StateError) else "invalid_response"
            self.store.set_attempt_failure(run_id, cursor, attempt_id, reason, False)
            raise StateError(reason) from None
        except Exception:
            self.store.set_attempt_failure(run_id, cursor, attempt_id, "provider_failure", True)
            raise StateError("provider_failure") from None
        self.hit("after_model_response", cursor)
        artifact = self.artifacts.put(encoded, settings.max_bytes)
        usage = (
            (response.usage.input_tokens, response.usage.output_tokens) if response.usage else None
        )
        self.store.commit_step(
            run_id,
            cursor,
            "MODEL",
            digest(
                canonical(
                    [
                        digest(context),
                        WORKLOAD,
                        row["config"],
                        [schema.model_dump() for schema in SCHEMAS],
                    ]
                )
            ),
            artifact,
            cursor,
            attempt_id=attempt_id,
            request_id=response.request_id,
            usage=usage,
        )
        self.hit("after_model_commit", cursor)

    def tool(
        self,
        run_id: str,
        cursor: int,
        selected: Calls,
        index: int,
        model_cursor: int,
        registry: Registry,
        settings: Settings,
    ) -> None:
        call = selected.calls[index]
        input_hash = digest(canonical(call.model_dump()))
        try:
            if call.name == EFFECT_TOOL:
                Empty.model_validate(call.arguments)
                effect_id = f"{run_id}:{cursor}:TOOL"
                receipt = self.store.receipt(run_id, effect_id, input_hash)
                if receipt is None:
                    self.store.reserve_tool(run_id, cursor, settings.max_tool_calls)
                    receipt = self.store.effect(run_id, cursor, effect_id, input_hash)
                    self.hit("after_effect_commit", cursor)
                result = ToolResult(call_id=call.call_id, data=receipt)
            else:
                self.store.reserve_tool(run_id, cursor, settings.max_tool_calls)
                result = registry.execute(call)
        except (ToolError, ValidationError):
            raise StateError("invalid_tool") from None
        artifact = self.artifacts.put(result.model_dump_json().encode(), settings.max_bytes)
        self.hit("after_tool_response", cursor)
        pending = model_cursor if index + 1 < len(selected.calls) else None
        self.store.commit_step(run_id, cursor, "TOOL", input_hash, artifact, pending)
        self.hit("after_tool_commit", cursor)

    def finalize(
        self,
        run_id: str,
        cursor: int,
        final: Final,
        row: Record,
        registry: Registry,
        settings: Settings,
    ) -> None:
        try:
            valid = report_matches(final.report, registry.report())
        except (ValueError, OSError, TypeError, ToolError, AttributeError, RecursionError):
            valid = False
        if not valid:
            raise StateError("invalid_report")
        artifact = self.artifacts.put(final.report.model_dump_json().encode(), settings.max_bytes)
        self.hit("after_artifact_write", cursor)
        source = self.store.steps(run_id)[row["pending_model"]]["artifact"]
        self.store.finish(run_id, cursor, "completed", artifact=artifact, input_hash=source)
        self.hit("after_terminal_commit", cursor)
