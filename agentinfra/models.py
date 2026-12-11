from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue

Fixture = Literal["safe", "unsafe"]
Token = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_-]+$")]
Evidence = Annotated[str, Field(min_length=1, max_length=128)]


class Schema(BaseModel):
    model_config = ConfigDict(
        strict=True, extra="forbid", frozen=True, revalidate_instances="always"
    )


class Finding(Schema):
    rule_id: Literal["SSH_OPEN_WORLD", "S3_PUBLIC_ACCESS_BLOCK_DISABLED"]
    severity: Literal["high"]
    evidence: Evidence


class Report(Schema):
    fixture: Fixture
    findings: Annotated[list[Finding], Field(max_length=32)]


class ToolCall(Schema):
    call_id: Token
    name: Token
    arguments: Annotated[dict[str, JsonValue], Field(max_length=8)]


class ToolResult(Schema):
    call_id: Token
    data: JsonValue


class Usage(Schema):
    input_tokens: Annotated[int, Field(ge=0)]
    output_tokens: Annotated[int, Field(ge=0)]


class ResponseMetadata(Schema):
    usage: Usage | None
    request_id: Token | None = None


class Calls(ResponseMetadata):
    kind: Literal["calls"] = "calls"
    calls: Annotated[list[ToolCall], Field(min_length=1, max_length=24)]


class Final(ResponseMetadata):
    kind: Literal["final"] = "final"
    report: Report


Response = Annotated[Calls | Final, Field(discriminator="kind")]


class Run(Schema):
    run_id: UUID
    started_at: AwareDatetime
    ended_at: AwareDatetime
    fixture: Fixture
    provider: Literal["mock", "openai_mock"]
    reason: Literal[
        "completed",
        "deadline",
        "model_limit",
        "tool_limit",
        "provider_timeout",
        "provider_failure",
        "invalid_response",
        "invalid_tool",
        "invalid_report",
        "byte_limit",
    ]
    model_attempts: Annotated[int, Field(ge=0, le=48)]
    tool_attempts: Annotated[int, Field(ge=0, le=96)]
    known_usage: Usage | None
    unknown_usage_attempts: Annotated[int, Field(ge=0, le=48)]
    report: Report | None


class Instruction(Schema):
    role: Literal["developer", "user"]
    content: Annotated[str, Field(min_length=1, max_length=65536)]


Message = Instruction | ToolCall | ToolResult


class ToolSchema(Schema):
    name: Token
    parameters: dict[str, JsonValue]


class Limits(Schema):
    seconds: Annotated[float, Field(gt=0, le=120)]
    max_bytes: Annotated[int, Field(ge=256, le=65536)]
    output_tokens: Annotated[int, Field(ge=1, le=4096)]
    model_attempts_remaining: Annotated[int, Field(ge=0, le=47)]
    tool_attempts_remaining: Annotated[int, Field(ge=0, le=96)]
