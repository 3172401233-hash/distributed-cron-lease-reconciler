import unittest

from reconciler.clock import SimClock
from reconciler.models import (
    ExecStatus,
    IntervalSpec,
    Schedule,
    ScheduleState,
    Trigger,
)
from reconciler.runtime import ReconcilerCluster
from reconciler.scheduler import Scheduler, SchedulerConfig
from reconciler.store import StoreLimits


def recording_jobs(events, schedule_ids):
    def make(sid):
        def job(trigger: Trigger):
            events.append((sid, trigger.planned_at, trigger.catch_up))
            return f"{sid}@{trigger.planned_at}"

        return job

    return {sid: make(sid) for sid in schedule_ids}


def make_cluster(clock=None, shards=4, config=None, limits=None, dedup=5000):
    clock = clock or SimClock(0.0)
    return ReconcilerCluster(
        clock,
        shard_count=shards,
        scheduler_config=config or SchedulerConfig(),
        limits=limits,
        sink_max_dedup=dedup,
    )


def succeeded_triggers(store):
    return [
        record.trigger.exec_key
        for record in store._records.values()
        if record.status is ExecStatus.SUCCEEDED
    ]


class ExactlyOnceTests(unittest.TestCase):
    def test_each_planned_point_runs_once_under_stable_cluster(self):
        clock = SimClock(0.0)
        cluster = make_cluster(clock)
        events = []
        jobs = recording_jobs(events, ["a", "b", "c"])
        cluster.deploy(
            [
                Schedule("a", IntervalSpec(5.0), generation=1),
                Schedule("b", IntervalSpec(7.0), generation=1),
                Schedule("c", IntervalSpec(11.0), generation=1),
            ]
        )
        for worker in ("w1", "w2", "w3"):
            cluster.add_worker(worker, jobs)
        cluster.simulate(60.0)

        keys = succeeded_triggers(cluster.store)
        self.assertEqual(len(keys), len(set(keys)))
        # Each trigger has exactly one authoritative execution record.
        for record in cluster.store._records.values():
            self.assertIsNotNone(record.owner)
        # External effects match exec records 1:1.
        self.assertEqual(len(cluster.sink._dedup), len(keys))
        self.assertEqual(cluster.sink.calls, len(keys))

        expected_a = [t for t in range(5, 61, 5)]
        ran_a = sorted(at for sid, at, catch_up in events if sid == "a")
        self.assertEqual(ran_a, expected_a)

    def test_two_workers_holding_same_shard_cannot_both_commit(self):
        clock = SimClock(0.0)
        cluster = make_cluster(clock, shards=1)
        events = []
        jobs = recording_jobs(events, ["job"])
        old = Scheduler(
            "old",
            cluster.store,
            cluster.sink,
            jobs,
            SchedulerConfig(),
        )
        new = Scheduler(
            "new",
            cluster.store,
            cluster.sink,
            jobs,
            SchedulerConfig(),
        )
        cluster.deploy([Schedule("job", IntervalSpec(5.0), generation=1)])

        old.tick()
        old_lease = old.owned[0]
        clock.advance(10.0)  # old lease expires; old worker is stale/hung
        new.tick()
        new_lease = new.owned[0]
        self.assertGreater(new_lease.token, old_lease.token)

        # The stale worker keeps ticking with its revoked local lease; the
        # store refuses its heartbeat and it never regains ownership.
        old.tick()
        self.assertNotIn(0, old.owned)

        # Even a stray in-flight commit carrying the old token is fenced.
        from reconciler.effects import EffectRequest
        from reconciler.models import FencingViolation

        with self.assertRaises(FencingViolation):
            cluster.sink.commit(
                EffectRequest("schedule:job", "stray", old_lease.token, "x"),
                lambda payload: events.append(("stray", 0, False)),
            )
        clock.advance(5.0)
        new.tick()

        keys = succeeded_triggers(cluster.store)
        self.assertEqual(len(keys), len(set(keys)))
        # Every recorded effect was produced by the new epoch only.
        for record in cluster.store._records.values():
            if record.status is ExecStatus.SUCCEEDED:
                self.assertEqual(record.token, new_lease.token)


class FailoverTests(unittest.TestCase):
    def test_takeover_completes_inside_ten_seconds(self):
        clock = SimClock(0.0)
        config = SchedulerConfig(tick_seconds=0.25, lease_ttl_seconds=9.0)
        cluster = make_cluster(clock, shards=2, config=config)
        events = []
        ids = [f"job{i}" for i in range(4)]
        jobs = recording_jobs(events, ids)
        cluster.deploy(
            [Schedule(sid, IntervalSpec(2.0), generation=1) for sid in ids]
        )
        primary = cluster.add_worker("primary", jobs)
        cluster.simulate(6.0)
        primary.stop()

        standby = cluster.add_worker("standby", jobs)
        takeover_at = None
        for _ in range(40):  # 40 * 0.25s = 10s
            cluster.simulate(0.25)
            if len(standby.owned) == cluster.store.shard_count:
                takeover_at = clock.time() - 6.0
                break
        self.assertIsNotNone(takeover_at)
        self.assertLessEqual(takeover_at, 10.0)
        cluster.simulate(12.0)
        keys = succeeded_triggers(cluster.store)
        self.assertEqual(len(keys), len(set(keys)))
        self.assertGreater(len(keys), 0)
        self.assertGreater(len(events), 0)


class ClockAdjustmentTests(unittest.TestCase):
    def test_backward_and_forward_jumps_keep_exactly_once(self):
        clock = SimClock(1000.0)
        cluster = make_cluster(clock)
        events = []
        jobs = recording_jobs(events, ["job"])
        cluster.deploy(
            [Schedule("job", IntervalSpec(10.0, anchor=1000.0), generation=1)]
        )
        cluster.add_worker("w1", jobs)
        cluster.simulate(25.0)
        before = set(succeeded_triggers(cluster.store))
        self.assertGreater(len(before), 0)

        # Backward NTP step: already executed triggers must be deduped, not rerun.
        clock.jump(1005.0)
        cluster.simulate(20.0)
        after_backward = set(succeeded_triggers(cluster.store))
        self.assertTrue(before.issubset(after_backward))
        self.assertEqual(
            len(cluster.store._records),
            len({r.trigger.exec_key for r in cluster.store._records.values()}),
        )

        # Forward NTP step: missed points must appear as catch-up or dead
        # letters, never as silent gaps.
        snapshot = set(succeeded_triggers(cluster.store))
        queued_before = cluster.store.total_catchup()
        clock.jump(clock.time() + 500.0)
        cluster.simulate(1.0)
        accounted = set(succeeded_triggers(cluster.store))
        accounted |= {dl.trigger.exec_key for dl in cluster.store.dead_letters()}
        queued = sum(
            cluster.store.catchup_size(shard)
            for shard in range(cluster.store.shard_count)
        )
        self.assertGreater(
            len(accounted) + queued, len(snapshot) + queued_before
        )


class CatchUpFairnessTests(unittest.TestCase):
    def setUp(self):
        self.config = SchedulerConfig(
            tick_seconds=0.25,
            max_slots_per_tick=10,
            catchup_fraction=0.2,
            max_catchup_lag_seconds=10_000.0,
        )

    def test_missed_points_are_replayed_explicitly_not_skipped(self):
        clock = SimClock(0.0)
        cluster = make_cluster(clock, config=self.config)
        events = []
        jobs = recording_jobs(events, ["job"])
        cluster.deploy([Schedule("job", IntervalSpec(5.0), generation=1)])
        worker = cluster.add_worker("w1", jobs)
        cluster.simulate(1.0)
        # Worker disappears: planned points are missed while no owner runs.
        worker.stop()
        clock.advance(40.0)
        # A replacement worker reconciles the gap on its first ticks.
        replacement = cluster.add_worker("w2", jobs)
        cluster.simulate(6.0)
        catchup_runs = [item for item in events if item[2]]
        self.assertGreater(len(catchup_runs), 0)
        planned = sorted(item[1] for item in events)
        self.assertEqual(planned, sorted(set(planned)))
        self.assertEqual(cluster.store.total_catchup(), 0)

    def test_catchup_cannot_starve_normal_traffic(self):
        clock = SimClock(0.0)
        limits = StoreLimits(max_catchup_per_shard=500)
        cluster = make_cluster(clock, shards=1, config=self.config, limits=limits)
        events = []
        jobs = recording_jobs(events, ["backlog", "normal"])
        # High-priority backlog schedule.
        cluster.deploy(
            [
                Schedule("backlog", IntervalSpec(1.0), priority=100, generation=1),
                Schedule("normal", IntervalSpec(2.0), priority=0, generation=1),
            ]
        )
        worker = cluster.add_worker("w1", jobs)
        cluster.simulate(1.0)
        worker.stop()
        clock.advance(120.0)  # build a large backlog with no live owner
        cluster.simulate(1.0)
        replacement = cluster.add_worker("w2", jobs)
        replacement.tick()
        backlog_queued = cluster.store.catchup_size(0)
        self.assertGreater(backlog_queued, 10)

        # Over the next window normal schedules must keep receiving slots.
        cluster.simulate(10.0)
        normal_runs = [item for item in events if item[0] == "normal"]
        self.assertGreater(len(normal_runs), 0)
        # Catch-up per tick is capped at 20% of the slot budget.
        for stats in (replacement.last_stats,):
            self.assertLessEqual(
                stats.catchup_run,
                int(self.config.max_slots_per_tick * self.config.catchup_fraction),
            )

    def test_aging_eventually_runs_low_priority_catchup(self):
        clock = SimClock(0.0)
        limits = StoreLimits(max_catchup_per_shard=500)
        config = SchedulerConfig(
            tick_seconds=0.25,
            max_slots_per_tick=10,
            catchup_fraction=1.0,
            aging_interval_seconds=1.0,
            max_catchup_lag_seconds=10_000.0,
        )
        cluster = make_cluster(clock, shards=1, config=config, limits=limits)
        events = []
        jobs = recording_jobs(events, ["high", "low"])
        cluster.deploy(
            [
                Schedule("high", IntervalSpec(1.0), priority=100, generation=1),
                Schedule("low", IntervalSpec(1.0), priority=0, generation=1),
            ]
        )
        worker = Scheduler("w1", cluster.store, cluster.sink, jobs, config)
        # Establish watermarks at t=0 without consuming future triggers.
        for schedule in cluster.store.list_active():
            cluster.store.set_watermark(schedule.key, 0.0)
        clock.advance(60.0)
        worker.tick()  # reconcile the 60s gap into catch-up
        self.assertGreater(cluster.store.catchup_size(0), 10)
        # Keep feeding high-priority entries while the old low-priority ones age.
        for _ in range(40):
            clock.advance(1.0)
            worker.tick()
        low_runs = [item for item in events if item[0] == "low"]
        self.assertGreater(len(low_runs), 0)

    def test_catchup_budget_is_global_across_shards(self):
        from reconciler.models import CatchUpEntry

        clock = SimClock(0.0)
        config = SchedulerConfig(
            tick_seconds=0.25,
            max_slots_per_tick=10,
            catchup_fraction=0.2,
            max_catchup_lag_seconds=10_000.0,
        )
        cluster = make_cluster(clock, shards=4, config=config)
        jobs = {}
        schedules = []
        # Pick four IDs deterministically so each lands on a distinct shard.
        probe = Scheduler("probe", cluster.store, cluster.sink, {}, config)
        schedule_ids = []
        covered = set()
        for index in range(100):
            sid = f"s{index}"
            shard = probe._shard_for(sid)
            if shard not in covered:
                covered.add(shard)
                schedule_ids.append(sid)
            if len(schedule_ids) == 4:
                break
        for sid in schedule_ids:
            schedules.append(Schedule(sid, IntervalSpec(5.0), generation=1))
            jobs[sid] = lambda trigger, sid=sid: sid
        cluster.deploy(schedules)
        shards_used = {probe._shard_for(sid) for sid in schedule_ids}
        self.assertEqual(len(shards_used), 4)
        for sid in schedule_ids:
            shard = probe._shard_for(sid)
            for point in range(5):
                cluster.store.enqueue_catchup(
                    shard,
                    CatchUpEntry(
                        Trigger(sid, 1, 5.0 + point, catch_up=True),
                        priority=0,
                        enqueued_at=0.0,
                    ),
                )
        worker = cluster.add_worker("w1", jobs)
        stats = worker.tick()
        self.assertLessEqual(stats.catchup_run, 2)  # 20% of 10 slots
        # The other entries remain queued across the shards.
        self.assertEqual(cluster.store.total_catchup(), 20 - stats.catchup_run)


class CatchUpSafetyTests(unittest.TestCase):
    def test_claimed_record_after_crash_is_taken_over_once(self):
        clock = SimClock(0.0)
        config = SchedulerConfig(
            tick_seconds=0.25,
            lease_ttl_seconds=9.0,
            max_slots_per_tick=10,
            catchup_fraction=1.0,
            max_catchup_lag_seconds=10_000.0,
        )
        cluster = make_cluster(clock, shards=1, config=config)
        events = []
        jobs = recording_jobs(events, ["job"])
        cluster.deploy([Schedule("job", IntervalSpec(5.0), generation=1)])

        old = Scheduler("old", cluster.store, cluster.sink, jobs, config)
        old.tick()
        old_lease = old.owned[0]
        # Simulate a claim that never reaches execution because the worker
        # crashes immediately afterwards.
        trigger = Trigger("job", 1, 5.0)
        record, created = cluster.store.claim_execution(
            trigger, "old", old_lease.token
        )
        self.assertTrue(created)
        self.assertIs(record.status, ExecStatus.CLAIMED)

        clock.advance(10.0)  # lease expires while the worker is dead
        new = Scheduler("new", cluster.store, cluster.sink, jobs, config)
        new.tick()
        new.tick()

        final = cluster.store.get_record(trigger.exec_key)
        self.assertIs(final.status, ExecStatus.SUCCEEDED)
        self.assertEqual(final.owner, "new")
        self.assertEqual(final.attempt, 2)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0][1], 5.0)

    def test_fenced_catchup_entry_is_requeued_not_lost(self):
        clock = SimClock(0.0)
        config = SchedulerConfig(
            tick_seconds=0.25,
            max_slots_per_tick=10,
            catchup_fraction=1.0,
            max_catchup_lag_seconds=10_000.0,
        )
        cluster = make_cluster(clock, shards=1, config=config)
        from reconciler.models import CatchUpEntry

        cluster.deploy([Schedule("job", IntervalSpec(5.0), generation=1)])
        trigger = Trigger("job", 1, 5.0, catch_up=True)
        self.assertTrue(
            cluster.store.enqueue_catchup(
                0, CatchUpEntry(trigger, priority=0, enqueued_at=0.0)
            )
        )
        # Hold shard 0 under another live owner so the rogue cannot acquire.
        cluster.store.acquire_lease(0, "owner", ttl=9.0)
        rogue = Scheduler(
            "rogue",
            cluster.store,
            cluster.sink,
            {"job": lambda t: "x"},
            config,
        )
        rogue.tick()
        self.assertEqual(cluster.store.catchup_size(0), 1)

    def test_entry_popped_then_orphaned_is_retried_by_new_owner(self):
        clock = SimClock(0.0)
        config = SchedulerConfig(
            tick_seconds=0.25,
            lease_ttl_seconds=9.0,
            max_slots_per_tick=10,
            catchup_fraction=1.0,
            max_catchup_lag_seconds=10_000.0,
        )
        cluster = make_cluster(clock, shards=1, config=config)
        events = []
        jobs = recording_jobs(events, ["job"])
        cluster.deploy([Schedule("job", IntervalSpec(5.0), generation=1)])
        old = Scheduler("old", cluster.store, cluster.sink, jobs, config)
        old.tick()

        from reconciler.models import CatchUpEntry

        trigger = Trigger("job", 1, 5.0, catch_up=True)
        cluster.store.enqueue_catchup(
            0, CatchUpEntry(trigger, priority=0, enqueued_at=0.0)
        )
        # Old worker stalls past expiry; a new owner takes over and arms the
        # fence with a higher token.
        clock.advance(10.0)
        new = Scheduler("new", cluster.store, cluster.sink, jobs, config)
        new.tick()
        new_lease = new.owned[0]

        # Simulate a stale in-flight pop on the old worker: it still holds
        # the revoked local lease while the queue entry is re-dispatched.
        from reconciler.effects import EffectRequest
        from reconciler.models import FencingViolation

        stale_lease = old.owned[0]
        with self.assertRaises(FencingViolation):
            cluster.sink.commit(
                EffectRequest(
                    "schedule:job", trigger.exec_key, stale_lease.token, "x"
                ),
                lambda payload: events.append(("rogue", 0, True)),
            )
        # The live owner completes the point through its own epoch.
        record, _ = cluster.store.claim_execution(
            trigger, "new", new_lease.token
        )
        self.assertEqual(record.owner, "new")
        cluster.store.complete_execution(
            trigger.exec_key, new_lease.token, ExecStatus.SUCCEEDED, "ok"
        )
        self.assertEqual(cluster.store.catchup_size(0), 0)
        self.assertEqual(
            cluster.store.get_record(trigger.exec_key).status,
            ExecStatus.SUCCEEDED,
        )


class RollbackIntegrationTests(unittest.TestCase):
    def test_rollback_does_not_revive_cancelled_catchup(self):
        clock = SimClock(0.0)
        cluster = make_cluster(clock)
        events = []
        jobs = recording_jobs(events, ["job"])
        cluster.deploy([Schedule("job", IntervalSpec(5.0), generation=1)])
        cluster.add_worker("w1", jobs)
        cluster.simulate(15.0)
        cluster.cancel("job")
        clock.advance(30.0)
        cluster.simulate(1.0)
        cancelled_runs = [item for item in events if item[0] == "job"]
        count_after_cancel = len(cancelled_runs)

        # Operator rolls the config file back to the old definition.
        cluster.deploy([Schedule("job", IntervalSpec(5.0), generation=1)])
        clock.advance(30.0)
        cluster.simulate(2.0)
        self.assertEqual(
            len([item for item in events if item[0] == "job"]),
            count_after_cancel,
        )
        self.assertIs(
            cluster.store.get_schedule("job").state, ScheduleState.CANCELLED
        )


if __name__ == "__main__":
    unittest.main()
