"""Render a bounded, read-only view of established run events."""

import re
from collections import Counter
from datetime import datetime
from typing import Protocol
from uuid import UUID

from agentinfra.storage.protocols import Record

PAGE_SIZE = 100
MAX_PAGES = 10
VISIBLE_EVENTS = {
    "run_created",
    "dispatch_pending",
    "dispatch_sent",
    "lease_acquired",
    "lease_lost",
    "worker_interrupted",
    "worker_shutdown",
    "takeover",
    "attempt_reserved",
    "attempt_ambiguous",
    "tool_effect_committed",
    "step_committed",
    "pause_requested",
    "cancel_requested",
    "paused",
    "resumed",
    "canceled",
    "completed",
    "failed",
    "dlq_detected",
    "message_acked",
}


class TimelineStore(Protocol):
    def status(self, run_id: str) -> Record: ...
    def events(self, run_id: str, after: int, limit: int) -> list[Record]: ...


def safe_worker(value: object) -> str | None:
    try:
        return str(UUID(value)) if isinstance(value, str) else None
    except ValueError:
        return None


def safe_time(value: object) -> str | None:
    if isinstance(value, str):
        try:
            timestamp = datetime.fromisoformat(value)
        except ValueError:
            return None
        if timestamp.tzinfo is not None:
            return timestamp.isoformat()
    return None


def read_timeline(store: TimelineStore, run_id: str) -> Record:
    status = store.status(run_id)
    rows = []
    after = 0
    complete = False
    for _ in range(MAX_PAGES):
        page = store.events(run_id, after, PAGE_SIZE)
        rows.extend(page)
        if len(page) < PAGE_SIZE:
            complete = True
            break
        after = page[-1]["id"]
    events = []
    reservations: Counter[int] = Counter()
    for row in rows:
        kind = row["kind"]
        if kind not in VISIBLE_EVENTS:
            continue
        if kind == "attempt_reserved":
            reservations[row["cursor"]] += 1
        worker = safe_worker(row.get("worker_id"))
        if worker is None and kind == "lease_acquired":
            detail = row.get("detail")
            if isinstance(detail, str):
                worker = safe_worker(detail.partition(":")[0])
        events.append(
            {
                "id": row["id"],
                "time": safe_time(row["time"]),
                "kind": kind,
                "cursor": row["cursor"],
                "worker_id": worker,
                "fence": row.get("fence"),
                "generation": row.get("generation"),
            }
        )
    reason = status.get("reason")
    if not isinstance(reason, str) or not re.fullmatch(r"[a-z0-9_]{1,64}", reason):
        reason = None
    return {
        "run_id": run_id,
        "status": status["status"],
        "reason": reason,
        "provider": status["provider"],
        "checkpoint": status["cursor"],
        "generation": status["generation"],
        "fence": status.get("fence"),
        "worker_id": safe_worker(status.get("owner")),
        "workers": list(
            dict.fromkeys(event["worker_id"] for event in events if event["worker_id"])
        ),
        "failure_observed_at": [
            event["time"]
            for event in events
            if event["kind"] in ("lease_lost", "worker_interrupted") and event["time"]
        ],
        "resumed_at": [
            event["time"]
            for event in events
            if event["kind"] in ("resumed", "takeover") and event["time"]
        ],
        "model_attempts": status["model_attempts"],
        "repeated_model_reservations": (
            sum(count - 1 for count in reservations.values()) if complete else None
        ),
        "ambiguous_attempts": status["ambiguous_attempts"],
        "committed_effects": status["effect_count"],
        "known_usage": status["known_usage"],
        "known_cost_usd": status.get("known_cost_usd"),
        "event_scan_complete": complete,
        "events": events,
    }


def render_timeline(timeline: Record) -> str:
    lines = [
        f"Run {timeline['run_id']} ({timeline['provider']})",
        f"{timeline['status']}  checkpoint={timeline['checkpoint']}  "
        f"generation={timeline['generation']}  fence={timeline['fence']}",
        f"Outcome reason: {timeline['reason'] or 'pending or unavailable'}",
        f"Model reservations: {timeline['model_attempts']}  repeats: "
        f"{timeline['repeated_model_reservations']}  ambiguous: {timeline['ambiguous_attempts']}",
        f"Committed effects: {timeline['committed_effects']}  "
        f"known usage: {timeline['known_usage'] or 'unavailable'}  "
        f"known request cost (USD): {timeline['known_cost_usd']}",
    ]
    if not timeline["event_scan_complete"]:
        lines.append("Event scan limit reached. The timeline shows an initial portion of the run.")
    for event in timeline["events"]:
        worker = f"  worker={event['worker_id']}" if event["worker_id"] else ""
        lines.append(
            f"{event['time'] or 'unknown time'}  {event['kind']}  cursor={event['cursor']}{worker}"
        )
    return "\n".join(lines)
