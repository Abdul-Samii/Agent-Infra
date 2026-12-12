from typing import Literal

from agentinfra.storage.leases import TERMINAL
from agentinfra.storage.protocols import Record

Action = Literal["pause", "resume", "cancel"]
ACTIONS = ("pause", "resume", "cancel")


class StateError(ValueError):
    pass


def pending_status(row: Record) -> str | None:
    return {"PAUSE": "PAUSED", "CANCEL": "CANCELED"}.get(row.get("control_intent"))


def transition(row: Record, action: Action, now: float) -> tuple[str, str] | None:
    status = row["status"]
    intent = row.get("control_intent", "NONE")
    if action == "resume":
        if status != "PAUSED" or now >= row["deadline"]:
            raise StateError("lifecycle_conflict")
        return "QUEUED", "NONE"
    target = "PAUSED" if action == "pause" else "CANCELED"
    if status == target or (status == "RUNNING" and intent == action.upper()):
        return None
    if status in TERMINAL or (action == "pause" and intent == "CANCEL"):
        raise StateError("lifecycle_conflict")
    if status == "RUNNING" and row["lease_until"] is not None and row["lease_until"] > now:
        return status, action.upper()
    if status in ("QUEUED", "RUNNING", "PAUSED"):
        return target, "NONE"
    raise StateError("lifecycle_conflict")


def control_result(run_id: str, status: str, intent: str, generation: int, changed: bool) -> Record:
    return {
        "id": run_id,
        "status": status,
        "control_intent": intent,
        "generation": generation,
        "changed": changed,
    }


def check_budget(config: dict, input_units: int, output_units: int) -> None:
    maximum_input = config.get("max_total_input_units")
    maximum_output = config.get("max_total_output_units")
    if maximum_input is not None and input_units > maximum_input:
        raise StateError("input_budget")
    if maximum_output is not None and output_units > maximum_output:
        raise StateError("output_budget")
