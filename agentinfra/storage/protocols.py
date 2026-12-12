from typing import Any, Protocol

Record = dict[str, Any]


class ArtifactStore(Protocol):
    def put(self, data: bytes, limit: int = 65536) -> str: ...
    def get(self, digest: str, limit: int = 65536) -> bytes: ...


class StateStore(Protocol):
    def clock(self) -> float: ...

    def submit(
        self,
        key_hash: str,
        input_hash: str,
        fixture: str,
        digest: str,
        config: str,
        duration: float,
        *,
        replay_of: str | None = None,
    ) -> tuple[str, bool]: ...

    def get(self, run_id: str) -> Record: ...
    def steps(self, run_id: str) -> list[Record]: ...
    def control_boundary(self, run_id: str, cursor: int) -> bool: ...

    def reserve_model(
        self,
        run_id: str,
        cursor: int,
        max_calls: int,
        max_retries: int,
        input_bound: int,
        output_bound: int,
    ) -> tuple[str, int]: ...

    def set_attempt_failure(
        self,
        run_id: str,
        cursor: int,
        attempt_id: str,
        reason: str,
        ambiguous: bool,
    ) -> None: ...

    def reserve_tool(self, run_id: str, cursor: int, maximum: int) -> None: ...
    def receipt(self, run_id: str, effect_id: str, input_hash: str) -> dict | None: ...
    def effect(self, run_id: str, cursor: int, effect_id: str, input_hash: str) -> dict: ...

    def commit_step(
        self,
        run_id: str,
        cursor: int,
        kind: str,
        input_hash: str,
        artifact: str,
        pending_model: int | None,
        *,
        attempt_id: str | None = None,
        request_id: str | None = None,
        usage: tuple[int, int] | None = None,
    ) -> None: ...

    def finish(
        self,
        run_id: str,
        cursor: int,
        reason: str,
        *,
        artifact: str | None = None,
        input_hash: str | None = None,
    ) -> None: ...
