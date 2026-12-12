"""Recompute evaluation verdicts and aggregates from the recorded observations."""

import hashlib
import json
import math
import statistics
from collections import Counter
from pathlib import Path

EXPECTED = {
    "safe": set(),
    "unsafe": {
        ("SSH_OPEN_WORLD", "high", "main.tf.json"),
        ("S3_PUBLIC_ACCESS_BLOCK_DISABLED", "high", "main.tf.json"),
    },
}
AFTER_COMMIT = {"after_model_commit", "after_tool_commit", "after_terminal_commit"}


def lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def matches_report(report: str | None, fixture: str, digest: str | None) -> tuple[bool, int, int]:
    if report is None or hashlib.sha256(report.encode()).hexdigest() != digest:
        return False, 0, len(EXPECTED[fixture])
    try:
        payload = json.loads(report)
        fixture_matches = payload["fixture"] == fixture
        if set(payload) != {"fixture", "findings"}:
            return False, 0, len(EXPECTED[fixture])
        findings = Counter(
            (item["rule_id"], item["severity"], item["evidence"]) for item in payload["findings"]
        )
    except (ValueError, KeyError, TypeError):
        return False, 0, len(EXPECTED[fixture])
    expected = Counter(EXPECTED[fixture])
    positive = sum((findings - expected).values())
    negative = sum((expected - findings).values())
    return fixture_matches and positive == negative == 0, positive, negative


def verify_row(row: dict, events: list[dict]) -> dict:
    status = row.get("status") or {}
    valid, false_positives, false_negatives = matches_report(
        row["report"],
        row["fixture"],
        status.get("report"),
    )
    dispatches = Counter(event["cursor"] for event in events if event["kind"] == "model_dispatch")
    initial_steps = {
        event["cursor"]
        for event in events
        if event["phase"] == "initial" and event["kind"] in AFTER_COMMIT
    }
    restarted = [event for event in events if event["phase"] == "replacement"]
    repeated = {
        event["cursor"]
        for event in restarted
        if event["kind"] in AFTER_COMMIT and event["cursor"] in initial_steps
    }
    initial_dispatches = {
        event["cursor"]
        for event in events
        if event["phase"] == "initial" and event["kind"] == "model_dispatch"
    }
    restarted_dispatches = {
        event["cursor"] for event in restarted if event["kind"] == "model_dispatch"
    }
    uncommitted_dispatches = (initial_dispatches - initial_steps) & restarted_dispatches
    retained = row["baseline"] != "stateless"
    after = row["steps"]
    committed = len(after) if retained else status.get("cursor")
    effect_rows = row["effects"]
    expected_effects = int(row["effect"])
    effect_count = status.get("effect_count")
    duplicate_effects = (
        max(0, effect_count - expected_effects) if effect_count is not None else None
    )
    success = (
        row["error"] is None
        and status.get("status") == "SUCCEEDED"
        and valid
        and effect_count == expected_effects
        and len(effect_rows) == expected_effects
        and committed == (12 if row["effect"] else 10)
        and len(dispatches) == (6 if row["effect"] else 5)
        and status["model_attempts"] == sum(dispatches.values())
    )
    if retained and after:
        success &= [step["cursor"] for step in after] == list(range(len(after)))
        success &= len({step["id"] for step in after}) == len(after)
        success &= after[-1]["artifact"] == status.get("report")
        success &= after[: len(row["prefix"])] == row["prefix"]
        success &= not repeated
    if row["effect"] and success:
        receipt = json.loads(effect_rows[0]["receipt"])
        success &= receipt["effect_id"] == effect_rows[0]["id"] and receipt["value"] == 1
        success &= effect_rows[0]["id"] == after[1]["id"]
    if row["fault"] is not None and row["error"] is None:
        success &= row["initial_exit"] == -9 and row["injection_ns"] is not None
        if row["baseline"] == "full":
            fence = 1 if row["fault"][0] == "after_terminal_commit" else 2
            success &= status["fence"] == fence
    return {
        "success": bool(success),
        "model_attempts": sum(dispatches.values()),
        "repeated_model_attempts": sum(count - 1 for count in dispatches.values()),
        "lost_uncommitted_model_calls": len(uncommitted_dispatches),
        "reexecuted_step_positions": len(repeated),
        "repeated_committed_steps": len(repeated) if retained else None,
        "effect_count": effect_count,
        "duplicate_effects": duplicate_effects,
        "false_positives": false_positives,
        "false_negatives": false_negatives,
    }


def distribution(values: list[float]) -> dict:
    values = sorted(values)
    count = len(values)
    return {
        "n": count,
        "median": statistics.median(values) if count else None,
        "p95": values[math.ceil(count * 0.95) - 1] if count else None,
        "min": values[0] if count else None,
        "max": values[-1] if count else None,
    }


def summarize(root: Path) -> dict:
    manifest = json.loads((root / "manifest.json").read_text())
    rows = lines(root / "trials.jsonl")
    events: dict[str, list[dict]] = {}
    for event in lines(root / "events.jsonl"):
        events.setdefault(event["trial_id"], []).append(event)
    planned = [item["trial_id"] for item in manifest["trials"]]
    if [row["trial_id"] for row in rows] != planned:
        raise ValueError("trial records do not match frozen schedule")
    groups: dict[str, list[dict]] = {}
    for plan, row in zip(manifest["trials"], rows, strict=True):
        if any(row[key] != value for key, value in plan.items()):
            raise ValueError("trial metadata differs from frozen schedule")
        observed = verify_row(row, events.get(row["trial_id"], []))
        if any(
            value is not None and value < 0
            for value in (
                row["recovery_latency_s"],
                row["first_resumed_progress_s"],
                row["failure_detected_s"],
                row["lease_acquired_s"],
            )
        ):
            raise ValueError("evidence timestamps are inconsistent")
        if observed != row["verdict"]:
            raise ValueError("recorded verdict disagrees with evidence")
        label = "effects" if row["effect"] else row["baseline"]
        group = label + "/" + (row["fault"][0] if row["fault"] else "no_fault")
        groups.setdefault(group, []).append(row)
    summary = {}
    for key, subset in sorted(groups.items()):
        ok = [row for row in subset if row["verdict"]["success"]]
        summary[key] = {
            "attempted": len(subset),
            "passed": len(ok),
            "failed": len(subset) - len(ok),
            "timed_out": sum(row["error"] == "timeout" for row in subset),
            "duration_s": distribution([row["duration_s"] for row in ok]),
            "false_positives": sum(row["verdict"]["false_positives"] for row in subset),
            "false_negatives": sum(row["verdict"]["false_negatives"] for row in subset),
            "first_resumed_progress_s": distribution(
                [
                    row["first_resumed_progress_s"]
                    for row in ok
                    if row["first_resumed_progress_s"] is not None
                ]
            ),
            "recovery_latency_s": distribution(
                [row["recovery_latency_s"] for row in ok if row["recovery_latency_s"] is not None]
            ),
            "recovery_latency_unavailable": sum(
                row["recovery_latency_s"] is None for row in subset
            ),
            "repeated_model_attempts": sum(
                row["verdict"]["repeated_model_attempts"] for row in subset
            ),
            "lost_uncommitted_model_calls": sum(
                row["verdict"]["lost_uncommitted_model_calls"] for row in subset
            ),
            "reexecuted_step_positions": sum(
                row["verdict"]["reexecuted_step_positions"] for row in subset
            ),
            "repeated_committed_steps": (
                None
                if key.startswith("stateless/")
                else sum(row["verdict"]["repeated_committed_steps"] for row in subset)
            ),
            "duplicate_effects": sum(row["verdict"]["duplicate_effects"] or 0 for row in subset),
            "effect_count_unavailable": sum(
                row["verdict"]["effect_count"] is None for row in subset
            ),
            "ambiguous_attempts": (
                None
                if key.startswith("stateless/")
                else sum((row.get("status") or {}).get("ambiguous_attempts", 0) for row in subset)
            ),
        }
    no_fault = {
        key: summary[f"{key}/no_fault"]["duration_s"]["median"]
        for key in ("stateless", "checkpoint", "full")
    }
    overhead = {
        key: value - no_fault["stateless"]
        if value is not None and no_fault["stateless"] is not None
        else None
        for key, value in no_fault.items()
        if key != "stateless"
    }
    return {
        "attempted": len(rows),
        "passed": sum(row["verdict"]["success"] for row in rows),
        "failed": sum(not row["verdict"]["success"] for row in rows),
        "groups": summary,
        "aws_model_request_cost_per_success_usd": (
            0 if any(row["verdict"]["success"] for row in rows) else None
        ),
        "no_fault_median_delta_vs_stateless_s": overhead,
        "storage_bytes_after_success": {
            name: distribution(
                [
                    row["storage_bytes"]
                    for row in rows
                    if row["baseline"] == name
                    and row["fault"] is None
                    and row["verdict"]["success"]
                ]
            )
            for name in no_fault
        },
    }


def report_markdown(summary: dict) -> str:
    output = [
        "# Local recovery evaluation",
        "",
        f"{summary['passed']} of {summary['attempted']} trials met the verification criteria.",
        "",
        "| Baseline and window | Passed / attempted | Median end-to-end (s) | P95 (s) |",
        "|---|---:|---:|---:|",
    ]
    for label, group in summary["groups"].items():
        duration = group["duration_s"]
        median = f"{duration['median']:.3f}" if duration["n"] else "—"
        p95 = f"{duration['p95']:.3f}" if duration["n"] else "—"
        output.append(f"| {label} | {group['passed']} / {group['attempted']} | {median} | {p95} |")
    output.extend(
        [
            "",
            "Nearest-rank P95 is descriptive for these small samples. Full-runtime latency",
            "includes local lease and visibility waiting. The checkpoint-only baseline",
            "restarts under the supervisor. The stateless baseline has no durable progress",
            "metric. AWS and paid model request costs were USD 0. Local compute cost was",
            "unmeasured.",
        ]
    )
    return "\n".join(output) + "\n"
