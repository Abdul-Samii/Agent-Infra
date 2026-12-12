from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Lease:
    run_id: str
    generation: int
    owner: str
    fence: int


@dataclass(frozen=True)
class Claim:
    outcome: Literal["acquired", "busy", "obsolete", "missing", "failed"]
    lease: Lease | None = None
    remaining: float = 0


TERMINAL = ("SUCCEEDED", "FAILED", "CANCELED")
