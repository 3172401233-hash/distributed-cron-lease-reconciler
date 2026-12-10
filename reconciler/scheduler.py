"""Single scheduler worker.

A worker ticks on a fixed period.  Each tick is a deterministic reconciliation
loop over the shards it owns:

1. renew or acquire leases (heartbeat / takeover);
2. reconcile every active schedule's trigger timeline against a persisted
   watermark, enqueuing missed points explicitly or dead-lettering them;
3. dispatch due normal triggers first, then a strictly bounded catch-up
   budget so normal traffic keeps at least 80% of the throughput baseline;
4. execute through the fenced, idempotent sink.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Callable, Optional

from reconciler.effects import EffectRequest, FencedSink
from reconciler.models import (
    CatchUpEntry,
    ExecStatus,
    FencingViolation,
    Lease,
    Schedule,
    ScheduleState,
    Trigger,
)

JobFn = Callable[[Trigger], object]


@dataclass
class SchedulerConfig:
    tick_seconds: float = 0.25
    lease_ttl_seconds: float = 9.0
    trigger_grace_seconds: float = 1.0
    max_catchup_lag_seconds: float = 3_600.0
    max_slots_per_tick: int = 32
    catchup_fraction: float = 0.2
    """At most this fraction of a tick's slots may be spent on catch-up."""
    aging_interval_seconds: float = 5.0
    """Every interval spent queued adds one effective-priority point."""


@dataclass
class TickStats:
    normal_run: int = 0
    catchup_run: int = 0
    dead_lettered: int = 0
    fence_rejections: int = 0
    idempotent_reuse: int = 0
    takeovers: int = 0


class Scheduler:
    def __init__(
        self,
        worker_id: str,
        store,
        sink: FencedSink,
        jobs: dict[str, JobFn],
        config: Optional[SchedulerConfig] = None,
    ) -> None:
        self.worker_id = worker_id
        self.store = store
        self.sink = sink
        self.jobs = jobs
        self.config = config or SchedulerConfig()
        self.owned: dict[int, Lease] = {}
        self.last_stats = TickStats()
        self._last_dispatch: dict[str, float] = {}
        self._stopped = False

    # ------------------------------------------------------------------ leases
    def stop(self) -> None:
        self._stopped = True

    def _reconcile_leases(self, stats: TickStats) -> None:
        ttl = self.config.lease_ttl_seconds
        for shard in range(self.store.shard_count):
            lease = self.owned.get(shard)
            if lease is not None:
                renewed = self.store.renew_lease(
                    shard, self.worker_id, lease.token, ttl
                )
                if renewed is not None:
                    self.owned[shard] = renewed
                    continue
                # We were revoked or expired.  Drop everything local; the
                # store is the only authority for re-acquisition.
                del self.owned[shard]

            current = self.store.current_lease(shard)
            if current is None:
                new_lease = self.store.acquire_lease(shard, self.worker_id, ttl)
                self.owned[shard] = new_lease
                stats.takeovers += 1
            elif current.owner == self.worker_id:
                self.owned[shard] = current

    # ------------------------------------------------------------- reconciliation
    def _reconcile_schedule(
        self, schedule: Schedule, stats: TickStats
    ) -> list[Trigger]:
        now = self.store.clock.time()
        key = schedule.key
        watermark = self.store.get_watermark(key)
        if watermark is None:
            # Brand-new schedule: only future triggers are relevant.  This
            # also prevents config rollback from manufacturing backfill.
            self.store.set_watermark(key, now)
            return []

        due: list[Trigger] = []
        horizon = now - self.config.trigger_grace_seconds
        next_at = schedule.spec.next_after(watermark)
        # Missed points classified (queued or dead-lettered) in one tick are
        # capped so a pathological clock jump cannot create unbounded work;
        # capped points keep their watermark and are revisited next tick.
        # Reaching the earliest on-time point is never capped.
        missed_budget = self.config.max_slots_per_tick * 4
        while next_at <= now:
            trigger = Trigger(schedule.schedule_id, schedule.generation, next_at)
            existing = self.store.get_record(trigger.exec_key)
            if existing is not None and existing.status in (
                ExecStatus.SUCCEEDED,
                ExecStatus.FAILED,
                ExecStatus.DEADLETTER,
            ):
                # Already terminally handled: advance past it.
                watermark = next_at
                next_at = schedule.spec.next_after(watermark)
                continue
            if next_at < now - self.config.max_catchup_lag_seconds:
                if missed_budget <= 0:
                    break
                missed_budget -= 1
                self.store.add_dead_letter(trigger, "exceeds_max_catchup_lag")
                stats.dead_lettered += 1
                watermark = next_at
            elif next_at >= horizon:
                # On-time window: claim immediately so the point is durably
                # accounted even if this worker crashes before dispatch.
                # The claim is idempotent and a dead-owner CLAIMED record is
                # taken over atomically by the next owner.
                shard = self._shard_for(schedule.schedule_id)
                lease = self.owned.get(shard)
                if lease is not None:
                    self.store.claim_execution(
                        trigger, self.worker_id, lease.token
                    )
                due.append(trigger)
                # Continue scanning so later on-time points stay visible to
                # the fair dispatcher.  Every point here is claimed first, so
                # advancing the watermark cannot lose it: a crash leaves a
                # CLAIMED record that the next owner takes over atomically.
                watermark = next_at
            else:
                if missed_budget <= 0:
                    break
                missed_budget -= 1
                # Genuinely missed (older than the grace window and never
                # claimed): record explicitly in the bounded catch-up queue.
                entry = CatchUpEntry(
                    trigger=trigger,
                    priority=schedule.priority,
                    enqueued_at=now,
                )
                shard = self._shard_for(schedule.schedule_id)
                if not self.store.enqueue_catchup(shard, entry):
                    self.store.add_dead_letter(trigger, "catchup_queue_full")
                    stats.dead_lettered += 1
                watermark = next_at
            next_at = schedule.spec.next_after(watermark)
        self.store.set_watermark(key, watermark)
        return due

    def _shard_for(self, schedule_id: str) -> int:
        digest = hashlib.blake2b(schedule_id.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % self.store.shard_count

    # ------------------------------------------------------------------ dispatch
    def _dispatch_budget(self) -> tuple[int, int]:
        total = self.config.max_slots_per_tick
        catchup_budget = int(total * self.config.catchup_fraction)
        normal_budget = total - catchup_budget
        return normal_budget, catchup_budget

    def _fair_normal_candidates(
        self, candidates: list[tuple[Schedule, Trigger]], budget: int
    ) -> list[tuple[Schedule, Trigger]]:
        """Pick normal triggers without starving any schedule.

        Round-robin by least-recently-dispatched schedule; within one schedule
        triggers stay in chronological order.
        """
        now = self.store.clock.time()
        by_schedule: dict[str, list[tuple[Schedule, Trigger]]] = {}
        for item in candidates:
            by_schedule.setdefault(item[0].schedule_id, []).append(item)
        for items in by_schedule.values():
            items.sort(key=lambda item: item[1].planned_at)

        chosen: list[tuple[Schedule, Trigger]] = []
        # Every schedule with a candidate gets a virtual dispatch stamp so a
        # point that cannot run this tick rotates to the back instead of
        # pinning the head of every future reconciliation.
        for schedule_id in by_schedule:
            self._last_dispatch.setdefault(schedule_id, now)
        while budget > 0 and by_schedule:
            for schedule_id in sorted(
                by_schedule,
                key=lambda sid: (self._last_dispatch.get(sid, -1.0), sid),
            ):
                if budget <= 0:
                    break
                items = by_schedule.get(schedule_id)
                if not items:
                    continue
                chosen.append(items.pop(0))
                self._last_dispatch[schedule_id] = now
                budget -= 1
                if not items:
                    del by_schedule[schedule_id]
        return chosen

    # ------------------------------------------------------------------ execute
    def _execute(
        self, schedule: Schedule, trigger: Trigger, stats: TickStats
    ) -> bool:
        shard = self._shard_for(schedule.schedule_id)
        lease = self.owned.get(shard)
        if lease is None:
            return False
        current = self.store.current_lease(shard)
        if current is None or current.token != lease.token:
            # Lost ownership between dispatch and execution.  Do nothing;
            # the new owner reconciles the same trigger.
            return False
        # Publish the authoritative token on the schedule's external resource
        # so any in-flight commit from a superseded epoch is fenced.
        self.sink.arm(f"schedule:{schedule.schedule_id}", lease.token)

        record, acquired = self.store.claim_execution(
            trigger, self.worker_id, lease.token
        )
        if not acquired:
            if record.status in (
                ExecStatus.SUCCEEDED,
                ExecStatus.FAILED,
                ExecStatus.DEADLETTER,
            ):
                stats.idempotent_reuse += 1
                return True
            if record.token != lease.token:
                # CLAIMED by another live owner: that owner handles it.
                return False
            # Already claimed by this worker during reconciliation; proceed
            # to execute the job exactly once.

        job = self.jobs.get(schedule.schedule_id)
        if job is None:
            self.store.complete_execution(
                record.trigger.exec_key, lease.token, ExecStatus.DEADLETTER
            )
            self.store.add_dead_letter(trigger, "no_job_registered")
            stats.dead_lettered += 1
            return True

        try:
            payload = job(trigger)
            request = EffectRequest(
                resource=f"schedule:{schedule.schedule_id}",
                exec_key=trigger.exec_key,
                token=lease.token,
                payload=payload,
            )
            result = self.sink.commit(request, lambda value: value)
            self.store.complete_execution(
                trigger.exec_key, lease.token, ExecStatus.SUCCEEDED, result
            )
            if trigger.catch_up:
                stats.catchup_run += 1
            else:
                stats.normal_run += 1
        except FencingViolation:
            # Old epoch / expired lease: the effect must not happen.  The
            # trigger stays claimed to a dead token and is reclaimed on the
            # next reconciliation pass of the live owner.
            stats.fence_rejections += 1
            return False
        except Exception as exc:  # job-level failure is terminal and explicit
            self.store.complete_execution(
                trigger.exec_key,
                lease.token,
                ExecStatus.FAILED,
                repr(exc),
            )
            self.store.add_dead_letter(trigger, f"job_failed:{exc!r}")
            stats.dead_lettered += 1
            return True
        return True

    # ---------------------------------------------------------------------- tick
    def tick(self) -> TickStats:
        stats = TickStats()
        if self._stopped:
            return stats
        self._reconcile_leases(stats)
        if not self.owned:
            self.last_stats = stats
            return stats

        active = [
            schedule
            for schedule in self.store.list_active()
            if self._shard_for(schedule.schedule_id) in self.owned
        ]
        # Reconcile least-recently-served schedules first so a fixed config
        # ordering cannot starve tail schedules of dispatch slots.
        active.sort(
            key=lambda item: (
                self._last_dispatch.get(item.schedule_id, -1.0),
                item.schedule_id,
            )
        )
        normal_budget, catchup_budget = self._dispatch_budget()

        reconcile_stats = TickStats()
        candidates: list[tuple[Schedule, Trigger]] = []
        for schedule in active:
            for trigger in self._reconcile_schedule(schedule, reconcile_stats):
                candidates.append((schedule, trigger))
        stats.dead_lettered += reconcile_stats.dead_lettered

        normal = self._fair_normal_candidates(candidates, normal_budget)
        for schedule, trigger in normal:
            self._execute(schedule, trigger, stats)

        now = self.store.clock.time()
        catchup_remaining = catchup_budget
        for shard in sorted(self.owned):
            if catchup_remaining <= 0:
                break
            entries = self.store.pop_catchup(
                shard,
                catchup_remaining,
                now,
                self.config.aging_interval_seconds,
            )
            for entry in entries:
                schedule = self.store.get_schedule(entry.trigger.schedule_id)
                if (
                    schedule is None
                    or schedule.state is not ScheduleState.ACTIVE
                    or schedule.generation != entry.trigger.generation
                ):
                    self.store.add_dead_letter(entry.trigger, "schedule_no_longer_active")
                    stats.dead_lettered += 1
                    continue
                catchup_trigger = Trigger(
                    entry.trigger.schedule_id,
                    entry.trigger.generation,
                    entry.trigger.planned_at,
                    catch_up=True,
                )
                completed = self._execute(schedule, catchup_trigger, stats)
                if not completed:
                    # Fenced or ownership lost: put the point back so it is
                    # retried by the authoritative owner instead of vanishing.
                    self.store.enqueue_catchup(shard, entry)
                    continue
                catchup_remaining -= 1
                if catchup_remaining <= 0:
                    break

        self.last_stats = stats
        return stats
