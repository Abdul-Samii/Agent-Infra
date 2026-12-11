import os
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field


class Settings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    max_model_calls: Annotated[int, Field(ge=1, le=48)] = 12
    max_tool_calls: Annotated[int, Field(ge=1, le=96)] = 24
    run_seconds: Annotated[float, Field(gt=0, le=600)] = 120
    provider_seconds: Annotated[float, Field(gt=0, le=120)] = 20
    max_bytes: Annotated[int, Field(ge=256, le=65536)] = 65536
    max_retries: Annotated[int, Field(ge=0, le=5)] = 2
    max_output_tokens: Annotated[int, Field(ge=1, le=4096)] = 1024
    model_id: (
        Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9._:-]+$")] | None
    ) = None

    @classmethod
    def from_env(cls) -> "Settings":
        values = {}
        for name in cls.model_fields:
            key = f"AGENTINFRA_{name.upper()}"
            if key in os.environ:
                values[name] = os.environ[key]
        return cls.model_validate_strings(values)
