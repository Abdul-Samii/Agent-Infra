import os
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator


class EnvironmentSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    @classmethod
    def from_env(cls) -> Self:
        values = {}
        for name in cls.model_fields:
            key = f"AGENTINFRA_{name.upper()}"
            if key in os.environ:
                values[name] = os.environ[key]
        return cls.model_validate_strings(values)


class Settings(EnvironmentSettings):
    max_model_calls: Annotated[int, Field(ge=1, le=48)] = 12
    max_tool_calls: Annotated[int, Field(ge=1, le=96)] = 24
    run_seconds: Annotated[float, Field(gt=0, le=600)] = 120
    provider_seconds: Annotated[float, Field(gt=0, le=120)] = 20
    max_bytes: Annotated[int, Field(ge=256, le=65536)] = 65536
    max_retries: Annotated[int, Field(ge=0, le=5)] = 2
    max_output_tokens: Annotated[int, Field(ge=1, le=4096)] = 1024
    max_total_input_units: Annotated[int, Field(ge=1, le=3145728)] | None = None
    max_total_output_units: Annotated[int, Field(ge=1, le=196608)] | None = None
    model_id: (
        Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9._:-]+$")] | None
    ) = None


class Scheduling(EnvironmentSettings):
    """Local timing and redrive policy, independent of submitted run settings."""

    lease_seconds: Annotated[float, Field(gt=0, le=600)] = 30
    visibility_seconds: Annotated[float, Field(gt=0, le=600)] = 45
    heartbeat_seconds: Annotated[float, Field(gt=0, le=120)] = 8
    poll_seconds: Annotated[float, Field(gt=0, le=10)] = 0.2
    repair_grace_seconds: Annotated[float, Field(ge=0, le=600)] = 10
    max_receives: Annotated[int, Field(ge=1, le=100)] = 8
    max_dispatch_attempts: Annotated[int, Field(ge=1, le=100)] = 5
    max_takeovers: Annotated[int, Field(ge=0, le=100)] = 5

    @model_validator(mode="after")
    def heartbeat_fits(self) -> "Scheduling":
        if self.heartbeat_seconds >= min(self.lease_seconds, self.visibility_seconds):
            raise ValueError("heartbeat must be shorter than the lease and the visibility timeout")
        return self
