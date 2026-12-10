import unittest

from reconciler.clock import SimClock
from reconciler.effects import EffectRequest, FencedSink
from reconciler.models import (
    ExecStatus,
    FencingViolation,
    IntervalSpec,
    Schedule,
    ScheduleState,
    Trigger,
)
from reconciler.store import MetadataStore, StoreLimits


def make_trigger(sid="s1", gen=1, at=100.0):
    return Trigger(sid, gen, at)


class LeaseTests(unittest.TestCase):
    def setUp(self):
        self.clock = SimClock(0.0)
        self.store = MetadataStore(self.clock, shard_count=2)

    def test_acquire_renew_expire_and_takeover(self):
        lease_a = self.store.acquire_lease(0, "a", ttl=9.0)
        self.assertEqual(lease_a.epoch, 1)
        renewed = self.store.renew_lease(0, "a", lease_a.token, 9.0)
        self.assertIsNotNone(renewed)
        self.assertEqual(renewed.token, lease_a.token)

        self.clock.advance(10.0)
        self.assertIsNone(self.store.current_lease(0))
        # Delayed heartbeat from the old worker must be refused.
        self.assertIsNone(self.store.renew_lease(0, "a", lease_a.token, 9.0))

        lease_b = self.store.acquire_lease(0, "b", ttl=9.0)
        self.assertEqual(lease_b.epoch, 2)
        self.assertGreater(lease_b.token, lease_a.token)

    def test_heartbeat_after_revocation_is_rejected(self):
        lease_a = self.store.acquire_lease(0, "a", ttl=9.0)
        self.clock.advance(10.0)
        lease_b = self.store.acquire_lease(0, "b", ttl=9.0)
        stale = self.store.renew_lease(0, "a", lease_a.token, 9.0)
        self.assertIsNone(stale)
        self.assertEqual(self.store.current_lease(0).token, lease_b.token)


class ExecutionClaimTests(unittest.TestCase):
    def setUp(self):
        self.clock = SimClock(0.0)
        self.store = MetadataStore(self.clock, shard_count=1)
        self.trigger = make_trigger()

    def test_claim_is_idempotent_for_same_trigger(self):
        lease = self.store.acquire_lease(0, "a", 9.0)
        record, created = self.store.claim_execution(self.trigger, "a", lease.token)
        self.assertTrue(created)
        again, created_again = self.store.claim_execution(
            self.trigger, "a", lease.token
        )
        self.assertFalse(created_again)
        self.assertEqual(again.trigger.exec_key, record.trigger.exec_key)

    def test_dead_owner_claimed_record_is_taken_over(self):
        lease_a = self.store.acquire_lease(0, "a", 9.0)
        record, _ = self.store.claim_execution(self.trigger, "a", lease_a.token)
        self.clock.advance(10.0)
        lease_b = self.store.acquire_lease(0, "b", 9.0)
        taken, created = self.store.claim_execution(
            self.trigger, "b", lease_b.token
        )
        self.assertTrue(created)
        self.assertEqual(taken.owner, "b")
        self.assertEqual(taken.attempt, 2)

        with self.assertRaises(FencingViolation):
            self.store.complete_execution(
                self.trigger.exec_key, lease_a.token, ExecStatus.SUCCEEDED
            )
        self.store.complete_execution(
            self.trigger.exec_key, lease_b.token, ExecStatus.SUCCEEDED, "ok"
        )


class FencedSinkTests(unittest.TestCase):
    def setUp(self):
        self.clock = SimClock(0.0)
        self.store = MetadataStore(self.clock, shard_count=1)
        self.sink = FencedSink(self.store, max_dedup_entries=4)

    def test_stale_epoch_and_expired_token_are_fenced(self):
        lease_a = self.store.acquire_lease(0, "a", 9.0)
        self.sink.arm("res", lease_a.token)
        self.clock.advance(10.0)
        lease_b = self.store.acquire_lease(0, "b", 9.0)
        self.sink.arm("res", lease_b.token)

        stale = EffectRequest("res", "k1", lease_a.token, None)
        with self.assertRaises(FencingViolation):
            self.sink.commit(stale, lambda payload: "side-effect")

        expired = EffectRequest("res", "k2", lease_a.token + 999, None)
        with self.assertRaises(FencingViolation):
            self.sink.commit(expired, lambda payload: "side-effect")
        self.assertEqual(self.sink.calls, 0)

    def test_commit_is_idempotent_and_dedup_is_bounded(self):
        lease = self.store.acquire_lease(0, "a", 9.0)
        self.sink.arm("res", lease.token)
        side_effects = []

        def action(payload):
            side_effects.append(payload)
            return f"result-{payload}"

        first = self.sink.commit(
            EffectRequest("res", "k", lease.token, "x"), action
        )
        second = self.sink.commit(
            EffectRequest("res", "k", lease.token, "x"), action
        )
        self.assertEqual(first, second)
        self.assertEqual(side_effects, ["x"])
        self.assertEqual(self.sink.replayed, 1)

        for index in range(6):
            self.sink.commit(
                EffectRequest("res", f"k{index}", lease.token, index), action
            )
        self.assertLessEqual(self.sink.dedup_size(), 4)


class ConfigRollbackTests(unittest.TestCase):
    def setUp(self):
        self.clock = SimClock(0.0)
        self.store = MetadataStore(self.clock, shard_count=1)
        self.spec = IntervalSpec(10.0)

    def test_cancelled_generation_survives_rollback(self):
        v1 = self.store.deploy([Schedule("job", self.spec, generation=1)])
        self.store.cancel("job")
        self.assertIs(
            self.store.get_schedule("job").state, ScheduleState.CANCELLED
        )
        # Rollback redeploys the old generation.
        self.store.deploy([Schedule("job", self.spec, generation=1)])
        self.assertIs(
            self.store.get_schedule("job").state, ScheduleState.CANCELLED
        )
        # A genuinely new generation may run again.
        self.store.deploy([Schedule("job", self.spec, generation=2)])
        self.assertIs(
            self.store.get_schedule("job").state, ScheduleState.ACTIVE
        )

    def test_watermarks_are_dropped_on_rollback(self):
        self.store.deploy([Schedule("job", self.spec, generation=1)])
        self.store.set_watermark("job#gen1", 123.0)
        self.store.deploy([Schedule("other", self.spec, generation=1)])
        self.assertIsNone(self.store.get_watermark("job#gen1"))


class BoundedMemoryTests(unittest.TestCase):
    def test_all_collections_hard_cap(self):
        clock = SimClock(0.0)
        limits = StoreLimits(
            max_schedules=3,
            max_exec_records=3,
            max_catchup_per_shard=2,
            max_dead_letters=2,
            max_tombstones=2,
            max_watermarks=2,
        )
        store = MetadataStore(clock, shard_count=1, limits=limits)
        spec = IntervalSpec(10.0)

        store.deploy([Schedule(f"j{i}", spec, generation=1) for i in range(3)])
        with self.assertRaises(ValueError):
            store.deploy([Schedule(f"j{i}", spec, generation=1) for i in range(4)])

        from reconciler.models import CatchUpEntry

        for i in range(5):
            trigger = Trigger("j0", 1, float(i))
            ok = store.enqueue_catchup(
                0, CatchUpEntry(trigger, priority=0, enqueued_at=0.0)
            )
            if i >= 2:
                self.assertFalse(ok)
        self.assertEqual(store.catchup_size(0), 2)

        for i in range(5):
            store.add_dead_letter(Trigger("j0", 1, float(i)), "test")
        self.assertEqual(len(store.dead_letters()), 2)

        for i in range(5):
            store.claim_execution(Trigger("j0", 1, 100.0 + i), "a", 1)
        self.assertEqual(store.record_count(), 3)

        for i in range(5):
            store.set_watermark(f"k{i}", float(i))
        stats = store.memory_stats()
        self.assertLessEqual(stats["watermarks"], 2)
        self.assertLessEqual(stats["exec_records"], 3)


if __name__ == "__main__":
    unittest.main()
