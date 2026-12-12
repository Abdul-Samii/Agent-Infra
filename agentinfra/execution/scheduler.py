import asyncio
import signal
import sqlite3
from collections.abc import Callable
from contextlib import suppress
from uuid import UUID, uuid4

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from agentinfra.config import Scheduling
from agentinfra.execution.engine import Worker
from agentinfra.queue.sqlite import MAX_MESSAGE_BYTES, Delivery, LocalQueue, Message
from agentinfra.storage.leases import TERMINAL, Lease
from agentinfra.storage.protocols import Record
from agentinfra.storage.sqlite import SQLite, StateError

BATCH = 100
TRANSPORT_ERRORS = (sqlite3.Error, BotoCoreError, ClientError)


class Reconciler:
    def __init__(
        self,
        store: SQLite,
        queue: LocalQueue,
        settings: Scheduling,
        *,
        after_send: Callable[[], None] | None = None,
    ):
        self.store = store
        self.queue = queue
        self.settings = settings
        self.after_send = after_send

    def run(self) -> dict[str, int]:
        counts = {"sent": 0, "send_errors": 0, "failed": 0, "dead_letters": 0}
        for dispatch in self.store.pending_dispatches(BATCH):
            run_id, generation = dispatch["run_id"], dispatch["generation"]
            if dispatch["attempts"] >= self.settings.max_dispatch_attempts:
                # A previous send can be durable even if the outbox still says PENDING.
                if self.queue.has_live(run_id, generation):
                    counts["sent"] += self.store.mark_sent(run_id, generation)
                else:
                    counts["failed"] += self.fail(
                        self.store.get(run_id), "dispatch_exhausted", "PENDING"
                    )
                continue
            retry = min(30, self.settings.poll_seconds * 2 ** min(dispatch["attempts"], 10))
            if dispatch["attempts"] + 1 == self.settings.max_dispatch_attempts:
                retry = max(retry, self.settings.repair_grace_seconds)
            if not self.store.reserve_dispatch(
                run_id,
                generation,
                self.settings.max_dispatch_attempts,
                retry,
            ):
                continue
            try:
                self.queue.send(Message(run_id=UUID(run_id), generation=generation))
            except sqlite3.Error:
                self.store.dispatch_error(run_id, generation)
                counts["send_errors"] += 1
                continue
            if self.after_send is not None:
                self.after_send()
            counts["sent"] += self.store.mark_sent(run_id, generation)

        retry_after = max(self.settings.repair_grace_seconds, self.settings.poll_seconds)
        for letter in self.queue.dead_letters(BATCH):
            if letter.run_id is not None:
                try:
                    row = self.store.get(letter.run_id)
                except StateError:
                    row = None
                if (
                    row is not None
                    and row["generation"] == letter.generation
                    and row["status"] not in (*TERMINAL, "PAUSED")
                ):
                    generation = row["generation"]
                    if (
                        self.queue.has_live(row["id"], generation)
                        or self.store.dispatch_status(row["id"], generation) != "SENT"
                        or not self.fail(row, "delivery_exhausted", "SENT")
                    ):
                        self.queue.mark_inspected(letter.id, retry_after)
                        continue
                    counts["failed"] += 1
            self.queue.mark_inspected(letter.id)
            counts["dead_letters"] += 1

        for row in self.store.stale_runs(BATCH, self.settings.repair_grace_seconds):
            if not self.queue.has_live(row["id"], row["generation"]) and not self.queue.has_dead(
                row["id"], row["generation"]
            ):
                counts["failed"] += self.fail(row, "delivery_missing", "SENT")
            self.store.defer_repair(row["id"], row["fence"], retry_after)
        return counts

    def fail(self, row: Record, reason: str, dispatch_status: str) -> bool:
        return self.store.fail_if_stranded(
            row["id"],
            row["generation"],
            row["fence"],
            row["cursor"],
            reason,
            dispatch_status=dispatch_status,
        )


class Scheduler:
    def __init__(
        self,
        store,
        queue,
        worker: Worker,
        settings: Scheduling,
        *,
        reconcile_inline: bool = True,
    ):
        self.store = store
        self.queue = queue
        self.worker = worker
        self.settings = settings
        self.owner = str(uuid4())
        self.reconciler = Reconciler(store, queue, settings) if reconcile_inline else None

    async def serve(self, *, once: bool = False) -> str | None:
        shutdown = asyncio.Event()
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, shutdown.set)
        loop.add_signal_handler(signal.SIGINT, shutdown.set)
        try:
            while not shutdown.is_set():
                run_id = await self.poll(shutdown)
                if once:
                    return run_id
                if run_id is None:
                    with suppress(TimeoutError):
                        await asyncio.wait_for(shutdown.wait(), self.settings.poll_seconds)
        finally:
            loop.remove_signal_handler(signal.SIGTERM)
            loop.remove_signal_handler(signal.SIGINT)
        return None

    async def poll(self, shutdown: asyncio.Event | None = None) -> str | None:
        shutdown = shutdown if shutdown is not None else asyncio.Event()
        if self.reconciler is not None:
            self.reconciler.run()
        delivery = self.queue.receive(self.settings.visibility_seconds, self.settings.max_receives)
        if delivery is None:
            # Receiving can move exhausted deliveries to the DLQ.
            if self.reconciler is not None:
                self.reconciler.run()
            return None
        try:
            if len(delivery.payload.encode()) > MAX_MESSAGE_BYTES:
                raise ValueError("message_size")
            message = Message.model_validate_json(delivery.payload)
        except (ValidationError, ValueError):
            self.queue.quarantine(delivery.receipt, "invalid_message")
            return None
        run_id = str(message.run_id)
        claim = self.store.claim(
            run_id,
            message.generation,
            self.owner,
            self.settings.lease_seconds,
            self.settings.max_takeovers,
        )
        if claim.outcome in ("obsolete", "failed"):
            self.queue.acknowledge(delivery.receipt)
            return run_id if claim.outcome == "failed" else None
        if claim.lease is None:
            delay = claim.remaining if claim.outcome == "busy" else self.settings.visibility_seconds
            self.queue.defer(delivery.receipt, min(delay, self.settings.visibility_seconds))
            return None

        stop = asyncio.Event()
        with self.store.owned(claim.lease):
            heartbeat = asyncio.create_task(self.heartbeat(claim.lease, delivery, stop))
            relay = asyncio.create_task(self.relay_stop(shutdown, stop))
            try:
                await self.worker.execute(run_id, stop)
            except StateError as error:
                if str(error) != "ownership_lost":
                    raise
            finally:
                for task in (heartbeat, relay):
                    task.cancel()
                await asyncio.gather(heartbeat, relay, return_exceptions=True)

        row = self.store.get(run_id)
        if row["status"] in (*TERMINAL, "PAUSED") or row["generation"] != message.generation:
            if self.queue.acknowledge(delivery.receipt):
                self.store.event(run_id, "message_acked", row["cursor"])
        elif shutdown.is_set() and self.store.release(claim.lease):
            released = self.store.get(run_id)
            if released["status"] in (*TERMINAL, "PAUSED"):
                self.queue.acknowledge(delivery.receipt)
            else:
                self.queue.defer(delivery.receipt, 0)
        return run_id

    @staticmethod
    async def relay_stop(shutdown: asyncio.Event, stop: asyncio.Event) -> None:
        await shutdown.wait()
        stop.set()

    async def heartbeat(self, lease: Lease, delivery: Delivery, stop: asyncio.Event) -> None:
        while True:
            await asyncio.sleep(self.settings.heartbeat_seconds)
            try:
                renewed = self.store.renew(lease, self.settings.lease_seconds)
            except (*TRANSPORT_ERRORS, StateError):
                renewed = False
            if not renewed:
                self.store.lease = None
                stop.set()
                with suppress(*TRANSPORT_ERRORS, StateError):
                    self.store.event(lease.run_id, "lease_lost", detail=str(lease.fence))
                return
            # Losing queue visibility can cause duplicates. The run lease remains authoritative.
            try:
                extended = self.queue.extend(delivery.receipt, self.settings.visibility_seconds)
            except TRANSPORT_ERRORS:
                extended = False
            if not extended:
                with suppress(*TRANSPORT_ERRORS, StateError):
                    self.store.event(lease.run_id, "visibility_lost", detail=str(lease.fence))
