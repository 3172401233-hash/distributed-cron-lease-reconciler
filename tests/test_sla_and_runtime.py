import time
import unittest

from reconciler.clock import SimClock
from reconciler.models import IntervalSpec, Schedule, Trigger
from reconciler.clock import RealClock
from reconciler.runtime import ReconcilerCluster
from reconciler.scheduler import SchedulerConfig


class JitterTests(unittest.TestCase):
    def test_trigger_latency_stays_under_one_second(self):
        clock = SimClock(0.0)
        config = SchedulerConfig(tick_seconds=0.25, trigger_grace_seconds=1.0)
        cluster = ReconcilerCluster(clock, shard_count=2, scheduler_config=config)
        latencies = []

        def job(trigger: Trigger):
            latencies.append(clock.time() - trigger.planned_at)
            return None

        cluster.deploy(
            [
                Schedule("a", IntervalSpec(1.0, anchor=0.25), generation=1),
                Schedule("b", IntervalSpec(3.0, anchor=0.25), generation=1),
            ]
        )
        cluster.add_worker("w1", {"a": job, "b": job})
        cluster.simulate(30.0)
        self.assertGreater(len(latencies), 20)
        self.assertLess(max(latencies), 1.0)
        # Typical scheduling is well within a tick.
        self.assertLess(sum(latencies) / len(latencies), 0.5)


class ThroughputTests(unittest.TestCase):
    def test_normal_throughput_keeps_eighty_percent_baseline(self):
        # Baseline: no catch-up pressure.  Stressed: a permanent backlog.
        def run_cluster(with_backlog: bool):
            clock = SimClock(0.0)
            config = SchedulerConfig(
                tick_seconds=0.25,
                max_slots_per_tick=10,
                catchup_fraction=0.2,
                max_catchup_lag_seconds=100_000.0,
            )
            cluster = ReconcilerCluster(
                clock, shard_count=1, scheduler_config=config
            )
            normal_events = []

            def normal_job(trigger: Trigger):
                normal_events.append(trigger.planned_at)
                return None

            jobs = {"normal": normal_job}
            schedules = [
                Schedule("normal", IntervalSpec(0.5, anchor=0.25), generation=1)
            ]
            if with_backlog:
                schedules.append(
                    Schedule(
                        "backlog",
                        IntervalSpec(0.5, anchor=0.25),
                        priority=100,
                        generation=1,
                    )
                )

                def backlog_job(trigger: Trigger):
                    return None

                jobs["backlog"] = backlog_job

            cluster.deploy(schedules)
            worker = cluster.add_worker("w1", jobs)
            if with_backlog:
                worker.stop()
                clock.advance(200.0)  # large backlog
                cluster.add_worker("w2", jobs)
            cluster.simulate(20.0)
            return len(normal_events)

        baseline = run_cluster(False)
        stressed = run_cluster(True)
        self.assertGreater(baseline, 0)
        self.assertGreaterEqual(stressed / baseline, 0.8)


class RealRuntimeSmokeTest(unittest.TestCase):
    def test_threaded_workers_share_store_safely(self):
        config = SchedulerConfig(tick_seconds=0.05, lease_ttl_seconds=1.0)
        cluster = ReconcilerCluster(
            RealClock(), shard_count=2, scheduler_config=config
        )
        events = []

        def job(trigger: Trigger):
            events.append(trigger.planned_at)
            return None

        cluster.deploy(
            [Schedule("live", IntervalSpec(0.1), generation=1)]
        )
        try:
            cluster.add_worker("thread-1", {"live": job}, simulate=False)
            time.sleep(0.6)
            cluster.add_worker("thread-2", {"live": job}, simulate=False)
            time.sleep(0.6)
        finally:
            cluster.shutdown()

        self.assertGreater(len(events), 0)
        # No duplicate side effects despite two live workers and lease moves.
        self.assertEqual(len(events), len(set(events)))


if __name__ == "__main__":
    unittest.main()
