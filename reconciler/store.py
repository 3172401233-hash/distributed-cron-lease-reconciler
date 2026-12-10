"""Bounded centralized metadata store.

The store is the single authority for lease ownership, configuration
generations, execution records, catch-up queues and dead letters.  Every
collection has an explicit capacity and eviction/overflow policy, so memory
usage is provably bounded.  A reentrant lock makes individual mutations
atomic; workers coordinate exclusively through these atomic operations.
"""

from __future__ import annotations

import threading
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Optional

from reconciler.models import (
    CatchUpEntry,
    DeadLetter,
    ExecRecord,
    ExecStatus,
    FencingViolation,
    Lease,
    Schedule,
    ScheduleState,
    Trigger,
)


@dataclass(frozen=True)
class StoreLimits:
    max_schedules: int = 10_000
    max_exec_records: int = 100_000
    max_catchup_per_shard: int = 5_000
    max_dead_letters: int = 10_000
    max_tombstones: int = 10_000
    max_watermarks: int = 10_000


class MetadataStore:
    def __init__(self, clock, shard_count: int, limits: Optional[StoreLimits] = None) -> None:
        if shard_count <= 0:
            raise ValueError("shard_count must be positive")
        self.clock = clock
        self.shard_count = shard_count
        self.limits = limits or StoreLimits()
        self._lock = threading.RLock()

        self._leases: dict[int, Lease] = {}
        self._next_token = 0

        self.config_version = 0
        self._schedules: "OrderedDict[str, Schedule]" = OrderedDict()
        # schedule_id -> generation that was cancelled.  Tombstones survive
        # rollbacks so a cancelled generation cannot be silently revived.
        self._tombstones: "OrderedDict[str, int]" = OrderedDict()

        self._records: "OrderedDict[str, ExecRecord]" = OrderedDict()
        self._catchup: dict[int, list[CatchUpEntry]] = {
            shard: [] for shard in range(shard_count)
        }
        self._dead_letters: deque[DeadLetter] = deque(maxlen=self.limits.max_dead_letters)
        self._watermarks: "OrderedDict[str, float]" = OrderedDict()

    # ------------------------------------------------------------------ leases
    def issue_token(self) -> int:
        with self._lock:
            self._next_token += 1
            return self._next_token

    def acquire_lease(self, shard: int, owner: str, ttl: float) -> Lease:
        """Take ownership of a shard.

        Returns a fresh lease with a new epoch and a new fencing token only
        when the shard is free or its previous lease has expired.  A live
        lease owned by anyone else is returned unchanged so callers cannot
        steal authority; a live owner re-acquiring its own shard gets the
        existing lease back and must use :meth:`renew_lease` for heartbeats.
        """
        self._validate_shard(shard)
        now = self.clock.time()
        with self._lock:
            current = self._leases.get(shard)
            if current is not None and current.valid_at(now):
                return current
            epoch = (current.epoch + 1) if current is not None else 1
            lease = Lease(
                shard_id=shard,
                owner=owner,
                epoch=epoch,
                token=self.issue_token(),
                acquired_at=now,
                expires_at=now + ttl,
            )
            self._leases[shard] = lease
            return lease

    def renew_lease(
        self, shard: int, owner: str, token: int, ttl: float
    ) -> Optional[Lease]:
        """Heartbeat.  Rejects expired, revoked or delayed heartbeats."""
        self._validate_shard(shard)
        now = self.clock.time()
        with self._lock:
            current = self._leases.get(shard)
            if current is None:
                return None
            if current.owner != owner or current.token != token:
                # The lease was revoked and reassigned: stale epoch.
                return None
            if not current.valid_at(now):
                # Delayed heartbeat arriving after expiry is never accepted.
                return None
            renewed = Lease(
                shard_id=shard,
                owner=owner,
                epoch=current.epoch,
                token=current.token,
                acquired_at=current.acquired_at,
                expires_at=now + ttl,
            )
            self._leases[shard] = renewed
            return renewed

    def current_lease(self, shard: int) -> Optional[Lease]:
        with self._lock:
            lease = self._leases.get(shard)
            if lease is None:
                return None
            return lease if lease.valid_at(self.clock.time()) else None

    def is_token_live(self, token: int) -> bool:
        now = self.clock.time()
        with self._lock:
            return any(
                lease.token == token and lease.valid_at(now)
                for lease in self._leases.values()
            )

    def _validate_shard(self, shard: int) -> None:
        if not 0 <= shard < self.shard_count:
            raise IndexError(f"shard {shard} out of range [0, {self.shard_count})")

    # ------------------------------------------------------------------ config
    def deploy(self, schedules: list[Schedule]) -> int:
        """Install a new configuration generation.

        Cancellation tombstones win over rollbacks: a schedule whose deployed
        generation is at or below a tombstoned generation stays cancelled.
        Watermarks belonging to keys absent from the new configuration are
        dropped, so rolling back never synthesizes retroactive catch-up work.
        """
        if len(schedules) > self.limits.max_schedules:
            raise ValueError("configuration exceeds max_schedules")
        with self._lock:
            self.config_version += 1
            incoming: "OrderedDict[str, Schedule]" = OrderedDict()
            for schedule in schedules:
                tombstoned_gen = self._tombstones.get(schedule.schedule_id)
                if (
                    tombstoned_gen is not None
                    and schedule.generation <= tombstoned_gen
                ):
                    schedule = Schedule(
                        schedule_id=schedule.schedule_id,
                        spec=schedule.spec,
                        priority=schedule.priority,
                        state=ScheduleState.CANCELLED,
                        generation=schedule.generation,
                    )
                incoming[schedule.schedule_id] = schedule
            self._schedules = incoming

            live_keys = {schedule.key for schedule in schedules}
            for key in list(self._watermarks):
                if key not in live_keys:
                    del self._watermarks[key]
            return self.config_version

    def cancel(self, schedule_id: str) -> None:
        with self._lock:
            schedule = self._schedules.get(schedule_id)
            if schedule is None:
                return
            self._schedules[schedule_id] = Schedule(
                schedule_id=schedule.schedule_id,
                spec=schedule.spec,
                priority=schedule.priority,
                state=ScheduleState.CANCELLED,
                generation=schedule.generation,
            )
            self._tombstones[schedule_id] = schedule.generation
            self._enforce_bound(self._tombstones, self.limits.max_tombstones)

    def get_schedule(self, schedule_id: str) -> Optional[Schedule]:
        with self._lock:
            return self._schedules.get(schedule_id)

    def list_schedules(self) -> list[Schedule]:
        with self._lock:
            return list(self._schedules.values())

    def list_active(self) -> list[Schedule]:
        with self._lock:
            return [
                schedule
                for schedule in self._schedules.values()
                if schedule.state is ScheduleState.ACTIVE
            ]

    # --------------------------------------------------------------- watermark
    def get_watermark(self, key: str) -> Optional[float]:
        with self._lock:
            return self._watermarks.get(key)

    def set_watermark(self, key: str, value: float) -> None:
        with self._lock:
            if key not in self._watermarks and len(self._watermarks) >= self.limits.max_watermarks:
                self._watermarks.popitem(last=False)
            self._watermarks[key] = value

    # ------------------------------------------------------------ exec records
    def claim_execution(
        self, trigger: Trigger, owner: str, token: int
    ) -> tuple[ExecRecord, bool]:
        """Atomically claim a trigger time point.

        Returns ``(record, created)``.  An existing record means another
        executor already owns or finished this exact time point; the caller
        reuses it idempotently.  A ``CLAIMED`` record whose owner token is no
        longer live is reassigned to the new owner (failover takeover).
        """
        now = self.clock.time()
        with self._lock:
            record = self._records.get(trigger.exec_key)
            if record is None:
                record = ExecRecord(
                    trigger=trigger,
                    owner=owner,
                    token=token,
                    status=ExecStatus.CLAIMED,
                    attempt=1,
                    updated_at=now,
                )
                self._records[trigger.exec_key] = record
                self._enforce_bound(self._records, self.limits.max_exec_records)
                return record, True

            if (
                record.status is ExecStatus.CLAIMED
                and not self.is_token_live(record.token)
            ):
                record.owner = owner
                record.token = token
                record.attempt += 1
                record.updated_at = now
                return record, True
            return record, False

    def complete_execution(
        self,
        exec_key: str,
        token: int,
        status: ExecStatus,
        result: object = None,
    ) -> ExecRecord:
        with self._lock:
            record = self._records.get(exec_key)
            if record is None:
                raise FencingViolation(
                    f"unknown execution {exec_key}; worker epoch is stale"
                )
            if record.token != token:
                raise FencingViolation(
                    f"token {token} is not the authoritative owner of {exec_key}"
                )
            record.status = status
            record.result = result
            record.updated_at = self.clock.time()
            return record

    def get_record(self, exec_key: str) -> Optional[ExecRecord]:
        with self._lock:
            return self._records.get(exec_key)

    def record_count(self) -> int:
        with self._lock:
            return len(self._records)

    # ---------------------------------------------------------------- catch-up
    def enqueue_catchup(self, shard: int, entry: CatchUpEntry) -> bool:
        """Add a missed trigger.  Returns False when the shard queue is full."""
        self._validate_shard(shard)
        with self._lock:
            queue = self._catchup[shard]
            if any(item.trigger.exec_key == entry.trigger.exec_key for item in queue):
                return True
            if len(queue) >= self.limits.max_catchup_per_shard:
                return False
            queue.append(entry)
            return True

    def pop_catchup(
        self, shard: int, budget: int, now: float, aging_interval: float
    ) -> list[CatchUpEntry]:
        """Pop up to ``budget`` entries, highest effective priority first.

        Effective priority grows with queue age so a high-priority backlog
        cannot starve older, lower-priority entries forever.
        """
        if budget <= 0:
            return []
        self._validate_shard(shard)
        with self._lock:
            queue = self._catchup[shard]
            for entry in queue:
                entry.age_boost = int((now - entry.enqueued_at) // aging_interval)
            indexed = list(enumerate(queue))
            indexed.sort(
                key=lambda pair: (
                    -pair[1].effective_priority,
                    pair[1].trigger.planned_at,
                    pair[0],
                )
            )
            chosen = indexed[:budget]
            chosen_indices = {index for index, _ in chosen}
            self._catchup[shard] = [
                entry for index, entry in enumerate(queue) if index not in chosen_indices
            ]
            return [entry for _, entry in chosen]

    def catchup_size(self, shard: int) -> int:
        with self._lock:
            return len(self._catchup[shard])

    def total_catchup(self) -> int:
        with self._lock:
            return sum(len(queue) for queue in self._catchup.values())

    # ------------------------------------------------------------- dead letters
    def add_dead_letter(self, trigger: Trigger, reason: str) -> None:
        with self._lock:
            self._dead_letters.append(
                DeadLetter(trigger=trigger, reason=reason, at=self.clock.time())
            )

    def dead_letters(self) -> list[DeadLetter]:
        with self._lock:
            return list(self._dead_letters)

    # ------------------------------------------------------------------- stats
    def memory_stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "leases": len(self._leases),
                "schedules": len(self._schedules),
                "tombstones": len(self._tombstones),
                "exec_records": len(self._records),
                "catchup": self.total_catchup(),
                "dead_letters": len(self._dead_letters),
                "watermarks": len(self._watermarks),
            }

    @staticmethod
    def _enforce_bound(ordered: OrderedDict, capacity: int) -> None:
        while len(ordered) > capacity:
            ordered.popitem(last=False)
