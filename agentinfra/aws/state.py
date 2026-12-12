import json
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from decimal import Decimal
from uuid import uuid4

from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.exceptions import ClientError

from agentinfra.storage.leases import TERMINAL, Claim, Lease
from agentinfra.storage.lifecycle import (
    Action,
    check_budget,
    control_result,
    pending_status,
    transition,
)
from agentinfra.storage.protocols import Record
from agentinfra.storage.sqlite import VERSION, StateError, now_iso

SERIALIZER = TypeSerializer()
DESERIALIZER = TypeDeserializer()


def aws_value(value):
    return SERIALIZER.serialize(Decimal(str(value)) if isinstance(value, float) else value)


def decode(item: dict) -> Record:
    values = {key: DESERIALIZER.deserialize(value) for key, value in item.items()}
    return {
        key: (int(value) if value == int(value) else float(value))
        if isinstance(value, Decimal)
        else value
        for key, value in values.items()
    }


class DynamoState:
    def __init__(self, client, table: str, *, clock: Callable[[], float] = time.time):
        self.client = client
        self.table = table
        self.clock = clock
        self.lease: Lease | None = None

    @staticmethod
    def pk(run_id: str) -> str:
        return f"RUN#{run_id}"

    def _read(self, pk: str, sk: str) -> Record | None:
        raw = self.client.get_item(
            TableName=self.table,
            Key={"pk": {"S": pk}, "sk": {"S": sk}},
            ConsistentRead=True,
        ).get("Item")
        return decode(raw) if raw else None

    def _put(self, item: Record, revision: int | None = None) -> dict:
        action = {
            "TableName": self.table,
            "Item": {key: aws_value(val) for key, val in item.items()},
        }
        if revision is not None:
            action.update(
                ConditionExpression="revision = :revision",
                ExpressionAttributeValues={":revision": aws_value(revision)},
            )
        elif item["sk"].startswith("ATTEMPT#") and item["status"] != "RESERVED":
            action.update(
                ConditionExpression="#status = :reserved",
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={":reserved": {"S": "RESERVED"}},
            )
        else:
            action["ConditionExpression"] = "attribute_not_exists(pk)"
        return {"Put": action}

    def _write(self, *actions: dict) -> bool:
        try:
            self.client.transact_write_items(
                TransactItems=list(actions),
                ClientRequestToken=str(uuid4()),
            )
        except ClientError as error:
            if error.response["Error"]["Code"] in {
                "TransactionCanceledException",
                "TransactionConflictException",
            }:
                reasons = error.response.get("CancellationReasons", [])
                if not reasons or all(
                    reason.get("Code") in ("None", "ConditionalCheckFailed", "TransactionConflict")
                    for reason in reasons
                ):
                    return False
            raise
        return True

    def _items(
        self, run_id: str, prefix: str, *, after: str | None = None, limit: int | None = None
    ) -> list[Record]:
        request = {
            "TableName": self.table,
            "ConsistentRead": True,
            "KeyConditionExpression": "pk = :pk AND begins_with(sk, :prefix)",
            "ExpressionAttributeValues": {":pk": {"S": self.pk(run_id)}, ":prefix": {"S": prefix}},
        }
        if after is not None:
            request["ExclusiveStartKey"] = {"pk": {"S": self.pk(run_id)}, "sk": {"S": after}}
        if limit is not None:
            request["Limit"] = limit
        records = []
        while True:
            page = self.client.query(**request)
            records.extend(decode(item) for item in page["Items"])
            if limit is not None or not page.get("LastEvaluatedKey"):
                return records
            request["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def get(self, run_id: str) -> Record:
        row = self._read(self.pk(run_id), "META")
        if row is None:
            raise StateError("unknown_run")
        row.setdefault("control_intent", "NONE")
        return row

    def _event(self, row: Record, kind: str, cursor: int, detail: str | None = None) -> Record:
        row["event_seq"] += 1
        sequence = row["event_seq"]
        return {
            "pk": row["pk"],
            "sk": f"EVENT#{sequence:020d}",
            "id": sequence,
            "run_id": row["id"],
            "time": now_iso(),
            "kind": kind,
            "cursor": cursor,
            "detail": detail,
            "version": row["version"],
            "worker_id": row["owner"],
            "fence": row["fence"],
            "generation": row["generation"],
        }

    def _mutate(self, run_id: str, change: Callable):
        for _ in range(8):
            row = self.get(run_id)
            revision = row["revision"]
            result, records = change(row)
            if records is None:
                return result
            row["revision"] += 1
            if self._write(self._put(row, revision), *(self._put(item) for item in records)):
                return result
        raise StateError("state_contention")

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
    ) -> tuple[str, bool]:
        key = f"REQUEST#{key_hash}"
        for _ in range(8):
            request = self._read(key, "META")
            if request is not None:
                if request["input_hash"] != input_hash:
                    raise StateError("request_conflict")
                return request["run_id"], False
            run_id = str(uuid4())
            row = {
                "pk": self.pk(run_id),
                "sk": "META",
                "id": run_id,
                "version": VERSION,
                "replay_of": replay_of,
                "fixture": fixture,
                "digest": digest,
                "config": config,
                "provider": "mock",
                "model": "fixture-v1",
                "status": "QUEUED",
                "reason": None,
                "created_at": now_iso(),
                "deadline": self.clock() + duration,
                "cursor": 0,
                "pending_model": None,
                "model_attempts": 0,
                "tool_attempts": 0,
                "report": None,
                "revision": 0,
                "event_seq": 0,
                "owner": None,
                "fence": 0,
                "generation": 1,
                "lease_until": None,
                "active_attempt": None,
                "cursor_attempts": 0,
                "last_attempt_reason": None,
                "ambiguous_attempts": 0,
                "effect_count": 0,
                "reserved_input_units": 0,
                "reserved_output_units": 0,
                "dispatch_status": "PENDING",
                "dispatch_attempts": 0,
                "next_try": 0,
            }
            events = [self._event(row, name, 0) for name in ("run_created", "dispatch_pending")]
            if self._write(
                self._put(row),
                self._put({"pk": key, "sk": "META", "run_id": run_id, "input_hash": input_hash}),
                *(self._put(event) for event in events),
            ):
                return run_id, True
        raise StateError("state_contention")

    def status(self, run_id: str) -> Record:
        row = self.get(run_id)
        keys = (
            "id",
            "version",
            "fixture",
            "digest",
            "provider",
            "model",
            "status",
            "reason",
            "created_at",
            "deadline",
            "cursor",
            "pending_model",
            "control_intent",
            "model_attempts",
            "tool_attempts",
            "report",
            "generation",
            "fence",
            "owner",
            "lease_until",
            "ambiguous_attempts",
            "reserved_input_units",
            "reserved_output_units",
            "effect_count",
        )
        return {
            **{key: row[key] for key in keys},
            "replay_of": row.get("replay_of"),
            "known_cost_usd": 0,
            "known_usage": None,
            "reserved_attempts": int(row["active_attempt"] is not None),
        }

    def steps(self, run_id: str) -> list[Record]:
        return self._items(run_id, "STEP#")

    def events(self, run_id: str, after: int, limit: int) -> list[Record]:
        self.get(run_id)
        return [
            {key: val for key, val in item.items() if key not in ("pk", "sk")}
            for item in self._items(run_id, "EVENT#", after=f"EVENT#{after:020d}", limit=limit)
        ]

    def event(self, run_id: str, kind: str, cursor: int = 0, detail: str | None = None) -> None:
        self._mutate(run_id, lambda row: (None, [self._event(row, kind, cursor, detail)]))

    @contextmanager
    def owned(self, lease: Lease) -> Iterator[None]:
        if self.lease is not None:
            raise StateError("worker_already_assigned")
        self.lease = lease
        try:
            yield
        finally:
            self.lease = None

    def _owns(self, row: Record, lease: Lease | None) -> bool:
        return (
            lease is not None
            and row["id"] == lease.run_id
            and row["status"] == "RUNNING"
            and row["owner"] == lease.owner
            and row["fence"] == lease.fence
            and row["generation"] == lease.generation
            and row["lease_until"] > self.clock()
        )

    def _current(self, row: Record, cursor: int, *, check_deadline: bool = True) -> None:
        if not self._owns(row, self.lease):
            raise StateError("ownership_lost")
        if row["cursor"] != cursor:
            raise StateError("stale_step")
        if check_deadline and self.clock() >= row["deadline"]:
            raise StateError("deadline")

    def _close_attempt(self, row: Record, attempt_id: str, status: str, **fields) -> Record:
        if row["active_attempt"] != attempt_id:
            raise StateError("stale_attempt")
        attempt = self._read(row["pk"], f"ATTEMPT#{attempt_id}")
        if attempt is None:
            raise StateError("invalid_attempt")
        row["active_attempt"] = None
        row["ambiguous_attempts"] += int(status == "AMBIGUOUS")
        row["last_attempt_reason"] = fields.get("reason")
        return {**attempt, **fields, "status": status}

    def _abandon_attempt(self, row: Record, reason: str) -> list[Record]:
        attempt_id = row["active_attempt"]
        if attempt_id is None:
            return []
        return [self._close_attempt(row, attempt_id, "AMBIGUOUS", reason=reason)]

    def _fail(self, row: Record, reason: str) -> list[Record]:
        records = self._abandon_attempt(row, reason)
        row.update(status="FAILED", reason=reason, owner=None, lease_until=None, pending_model=None)
        return [*records, self._event(row, "failed", row["cursor"], reason)]

    def _apply_control(self, row: Record, target: str) -> list[Record]:
        records = self._abandon_attempt(row, "worker_lost")
        row.update(status=target, control_intent="NONE", owner=None, lease_until=None)
        if target == "CANCELED":
            row.update(reason="canceled", pending_model=None)
        return [*records, self._event(row, target.lower(), row["cursor"])]

    def control(self, run_id: str, action: Action, request_key: str | None = None) -> Record:
        def change(row):
            generation = row["generation"]
            if action == "resume":
                if request_key is None:
                    raise StateError("resume_key_required")
                key = f"RESUME#{request_key}"
                existing = self._read(row["pk"], key)
                if existing:
                    return control_result(
                        run_id,
                        "QUEUED",
                        "NONE",
                        existing["generation"],
                        False,
                    ), None
            outcome = transition(row, action, self.clock())
            if outcome is None:
                return control_result(
                    run_id,
                    row["status"],
                    row["control_intent"],
                    generation,
                    False,
                ), None
            status, intent = outcome
            if action == "resume":
                generation += 1
                row.update(
                    status="QUEUED",
                    generation=generation,
                    dispatch_status="PENDING",
                    dispatch_attempts=0,
                    next_try=0,
                    dlq_observed=False,
                )
                records = [
                    {"pk": row["pk"], "sk": key, "generation": generation},
                    self._event(row, "resumed", row["cursor"]),
                    self._event(row, "dispatch_pending", row["cursor"]),
                ]
            elif intent != "NONE":
                row["control_intent"] = intent
                records = [self._event(row, action + "_requested", row["cursor"])]
            else:
                records = self._apply_control(row, status)
            return control_result(run_id, status, intent, generation, True), records

        return self._mutate(run_id, change)

    def control_boundary(self, run_id: str, cursor: int) -> bool:
        def change(row):
            self._current(row, cursor, check_deadline=False)
            status = pending_status(row)
            return (True, self._apply_control(row, status)) if status else (False, None)

        # The worker can skip a write when there is no intent. Reservations and
        # terminal commits still check the latest revision inside their mutations.
        if not pending_status(self.get(run_id)):
            return False
        return self._mutate(run_id, change)

    def claim(
        self, run_id: str, generation: int, owner: str, seconds: float, max_takeovers: int
    ) -> Claim:
        def change(row):
            if row["generation"] != generation or row["status"] in (*TERMINAL, "PAUSED"):
                return Claim("obsolete"), None
            now = self.clock()
            if row["lease_until"] is not None and row["lease_until"] > now:
                return Claim("busy", remaining=row["lease_until"] - now), None
            if target := pending_status(row):
                return Claim("obsolete"), self._apply_control(row, target)
            interrupted = row["status"] == "RUNNING"
            takeovers = row.get("takeovers", max(0, row["fence"] - 1))
            if row["deadline"] <= now or (interrupted and takeovers >= max_takeovers):
                reason = "deadline" if row["deadline"] <= now else "takeover_limit"
                return Claim("failed"), self._fail(row, reason)
            row["takeovers"] = takeovers + int(interrupted)
            records = self._abandon_attempt(row, "worker_lost")
            fence = row["fence"] + 1
            row.update(status="RUNNING", owner=owner, fence=fence, lease_until=now + seconds)
            records.append(self._event(row, "lease_acquired", row["cursor"], f"{owner}:{fence}"))
            if interrupted:
                records.append(self._event(row, "takeover", row["cursor"], str(fence)))
            return Claim("acquired", Lease(run_id, generation, owner, fence)), records

        try:
            return self._mutate(run_id, change)
        except StateError as error:
            if str(error) == "unknown_run":
                return Claim("missing")
            raise

    def renew(self, lease: Lease, seconds: float) -> bool:
        def change(row):
            if not self._owns(row, lease):
                return False, None
            row["lease_until"] = self.clock() + seconds
            return True, [self._event(row, "lease_renewed", row["cursor"], str(lease.fence))]

        return self._mutate(lease.run_id, change)

    def release(self, lease: Lease) -> bool:
        def change(row):
            if not self._owns(row, lease):
                return False, None
            if target := pending_status(row):
                return True, self._apply_control(row, target)
            records = self._abandon_attempt(row, "worker_shutdown")
            row.update(status="QUEUED", owner=None, lease_until=None)
            return True, [*records, self._event(row, "worker_shutdown", row["cursor"])]

        return self._mutate(lease.run_id, change)

    def reserve_model(
        self,
        run_id: str,
        cursor: int,
        max_calls: int,
        max_retries: int,
        input_bound: int,
        output_bound: int,
    ) -> tuple[str, int]:
        def change(row):
            self._current(row, cursor)
            if pending_status(row):
                raise StateError("control_pending")
            if row["model_attempts"] >= max_calls:
                raise StateError("model_limit")
            if row["cursor_attempts"] > max_retries:
                raise StateError(row["last_attempt_reason"] or "retry_limit")
            if row["active_attempt"] is not None:
                raise StateError("attempt_already_reserved")
            check_budget(
                json.loads(row["config"]),
                row["reserved_input_units"] + input_bound,
                row["reserved_output_units"] + output_bound,
            )
            attempt_id = str(uuid4())
            ordinal = row["model_attempts"] + 1
            row["model_attempts"] = ordinal
            row["cursor_attempts"] += 1
            row["active_attempt"] = attempt_id
            row["reserved_input_units"] += input_bound
            row["reserved_output_units"] += output_bound
            attempt = {
                "pk": row["pk"],
                "sk": f"ATTEMPT#{attempt_id}",
                "id": attempt_id,
                "cursor": cursor,
                "ordinal": ordinal,
                "status": "RESERVED",
                "input_bound": input_bound,
                "output_bound": output_bound,
                "created_at": now_iso(),
            }
            return (attempt_id, ordinal), [
                attempt,
                self._event(
                    row,
                    "attempt_reserved",
                    cursor,
                    attempt_id,
                ),
            ]

        return self._mutate(run_id, change)

    def set_attempt_failure(
        self, run_id: str, cursor: int, attempt_id: str, reason: str, ambiguous: bool
    ) -> None:
        def change(row):
            self._current(row, cursor, check_deadline=False)
            status = "AMBIGUOUS" if ambiguous else "FAILED"
            attempt = self._close_attempt(row, attempt_id, status, reason=reason)
            return None, [attempt, self._event(row, "attempt_" + status.lower(), cursor, reason)]

        self._mutate(run_id, change)

    def reserve_tool(self, run_id: str, cursor: int, maximum: int) -> None:
        def change(row):
            self._current(row, cursor)
            if pending_status(row):
                raise StateError("control_pending")
            if row["tool_attempts"] >= maximum:
                raise StateError("tool_limit")
            row["tool_attempts"] += 1
            return None, [self._event(row, "tool_reserved", cursor)]

        self._mutate(run_id, change)

    def _step(self, row: Record, kind: str, input_hash: str, artifact: str) -> Record:
        cursor = row["cursor"]
        row["cursor"] += 1
        return {
            "pk": row["pk"],
            "sk": f"STEP#{cursor:06d}",
            "run_id": row["id"],
            "cursor": cursor,
            "id": f"{row['id']}:{cursor}:{kind}",
            "kind": kind,
            "input_hash": input_hash,
            "artifact": artifact,
            "committed_at": now_iso(),
        }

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
    ) -> None:
        def change(row):
            self._current(row, cursor)
            records = []
            if attempt_id is not None:
                records.append(
                    self._close_attempt(
                        row,
                        attempt_id,
                        "RECORDED",
                        request_id=request_id,
                        input_tokens=usage[0] if usage else None,
                        output_tokens=usage[1] if usage else None,
                    )
                )
            row.update(pending_model=pending_model, cursor_attempts=0, last_attempt_reason=None)
            return None, [
                *records,
                self._step(row, kind, input_hash, artifact),
                self._event(row, "step_committed", cursor, kind),
            ]

        self._mutate(run_id, change)

    def receipt(self, run_id: str, effect_id: str, input_hash: str) -> dict | None:
        record = self._read(self.pk(run_id), f"EFFECT#{effect_id}")
        if record is None:
            return None
        if record["input_hash"] != input_hash:
            raise StateError("effect_conflict")
        return {"effect_id": effect_id, "value": record["value"]}

    def effect(self, run_id: str, cursor: int, effect_id: str, input_hash: str) -> dict:
        def change(row):
            self._current(row, cursor)
            receipt = self.receipt(run_id, effect_id, input_hash)
            if receipt is not None:
                return receipt, None
            row["effect_count"] += 1
            receipt = {"effect_id": effect_id, "value": row["effect_count"]}
            record = {
                "pk": row["pk"],
                "sk": f"EFFECT#{effect_id}",
                "input_hash": input_hash,
                "value": receipt["value"],
                "created_at": now_iso(),
            }
            return receipt, [record, self._event(row, "tool_effect_committed", cursor)]

        return self._mutate(run_id, change)

    def finish(
        self,
        run_id: str,
        cursor: int,
        reason: str,
        *,
        artifact: str | None = None,
        input_hash: str | None = None,
    ) -> None:
        def change(row):
            self._current(row, cursor, check_deadline=False)
            if target := pending_status(row):
                return None, self._apply_control(row, target)
            if artifact is not None and self.clock() >= row["deadline"]:
                raise StateError("deadline")
            if (artifact is None) != (input_hash is None):
                raise StateError("invalid_terminal_record")
            if artifact is None:
                return None, self._fail(row, reason)
            records = self._abandon_attempt(row, reason)
            records.append(self._step(row, "FINAL", input_hash, artifact))
            records.append(self._event(row, "step_committed", cursor, "FINAL"))
            row.update(
                status="SUCCEEDED",
                reason=reason,
                report=artifact,
                owner=None,
                lease_until=None,
                pending_model=None,
            )
            return None, [*records, self._event(row, "completed", row["cursor"], reason)]

        self._mutate(run_id, change)

    def admin_page(self, after: dict | None, limit: int) -> tuple[list[Record], dict | None]:
        request = {
            "TableName": self.table,
            "Limit": limit,
            "ConsistentRead": True,
            "FilterExpression": "sk = :meta AND begins_with(pk, :run)",
            "ExpressionAttributeValues": {":meta": {"S": "META"}, ":run": {"S": "RUN#"}},
        }
        if after:
            request["ExclusiveStartKey"] = after
        page = self.client.scan(**request)
        return [decode(item) for item in page["Items"]], page.get("LastEvaluatedKey")

    def reserve_dispatch(self, run_id: str, generation: int, maximum: int, retry: float) -> bool:
        def change(row):
            now = self.clock()
            if (
                row["generation"] != generation
                or row["dispatch_status"] != "PENDING"
                or row["status"] not in ("QUEUED", "RUNNING")
                or row["dispatch_attempts"] >= maximum
                or row["next_try"] > now
                or row["deadline"] <= now
            ):
                return False, None
            row["next_try"] = now + retry
            row["dispatch_attempts"] += 1
            return True, []

        return self._mutate(run_id, change)

    def mark_sent(self, run_id: str, generation: int) -> bool:
        def change(row):
            if row["generation"] != generation or row["dispatch_status"] != "PENDING":
                return False, None
            row["dispatch_status"] = "SENT"
            return True, [self._event(row, "dispatch_sent", row["cursor"])]

        return self._mutate(run_id, change)

    def fail_expired(self, run_id: str, generation: int) -> bool:
        def change(row):
            now = self.clock()
            if (
                row["generation"] != generation
                or row["status"] not in ("QUEUED", "RUNNING")
                or row["deadline"] > now
                or (row["lease_until"] is not None and row["lease_until"] > now)
            ):
                return False, None
            if target := pending_status(row):
                return True, self._apply_control(row, target)
            reason = "delivery_exhausted" if row.get("dlq_observed") else "deadline"
            return True, self._fail(row, reason)

        return self._mutate(run_id, change)

    def observe_dead(self, run_id: str, generation: int) -> None:
        def change(row):
            if (
                row["generation"] != generation
                or row["status"] in (*TERMINAL, "PAUSED")
                or row.get("dlq_observed")
            ):
                return None, None
            row["dlq_observed"] = True
            return None, [self._event(row, "dlq_detected", row["cursor"])]

        self._mutate(run_id, change)
