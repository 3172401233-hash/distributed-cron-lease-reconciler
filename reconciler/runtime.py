"""Cluster facade and the real threaded runtime.

:class:`ReconcilerCluster` wires a metadata store, a fenced sink and a set of
scheduler workers together.  In simulation mode ticks are driven by
:class:`~reconciler.kernel.SimKernel`; in live mode every worker owns a
daemon thread that ticks against :class:`~reconciler.clock.RealClock`.
"""

from __future__ import annotations
import threading

from reconciler.effects import FencedSink
from reconciler.kernel import SimKernel
from reconciler.scheduler import Scheduler, SchedulerConfig
from reconciler.store import MetadataStore, StoreLimits

__all__ = ["ReconcilerCluster"]


class ReconcilerCluster:
    def __init__(
        self,
        clock,
        shard_count: int = 4,
        scheduler_config: SchedulerConfig | None = None,
        limits: StoreLimits | None = None,
        sink_max_dedup: int = 50_000,
    ) -> None:
        self.clock = clock
        self.store = MetadataStore(clock, shard_count, limits)
        self.sink = FencedSink(self.store, max_dedup_entries=sink_max_dedup)
        self.config = scheduler_config or SchedulerConfig()
        self._workers: dict[str, Scheduler] = {}
        self._threads: dict[str, threading.Thread] = {}
        self._stop_events: dict[str, threading.Event] = {}
        self._kernel: SimKernel | None = None

    # ------------------------------------------------------------------- config
    def deploy(self, schedules) -> int:
        return self.store.deploy(list(schedules))

    def cancel(self, schedule_id: str) -> None:
        self.store.cancel(schedule_id)

    # ------------------------------------------------------------------ workers
    def add_worker(
        self,
        worker_id: str,
        jobs: dict | None = None,
        simulate: bool = True,
    ) -> Scheduler:
        scheduler = Scheduler(
            worker_id=worker_id,
            store=self.store,
            sink=self.sink,
            jobs=dict(jobs or {}),
            config=self.config,
        )
        self._workers[worker_id] = scheduler
        if simulate:
            if self._kernel is None:
                self._kernel = SimKernel(self.clock)
            self._kernel.add_scheduler(scheduler)
        else:
            stop_event = threading.Event()
            thread = threading.Thread(
                target=self._run,
                args=(scheduler, stop_event),
                name=f"scheduler-{worker_id}",
                daemon=True,
            )
            self._stop_events[worker_id] = stop_event
            self._threads[worker_id] = thread
            thread.start()
        return scheduler

    def remove_worker(self, worker_id: str) -> None:
        scheduler = self._workers.pop(worker_id, None)
        if scheduler is not None:
            scheduler.stop()
        event = self._stop_events.pop(worker_id, None)
        if event is not None:
            event.set()
        thread = self._threads.pop(worker_id, None)
        if thread is not None:
            thread.join(timeout=self.config.lease_ttl_seconds)

    def _run(self, scheduler: Scheduler, stop_event: threading.Event) -> None:
        while not stop_event.wait(self.config.tick_seconds):
            scheduler.tick()

    def simulate(self, seconds: float) -> None:
        if self._kernel is None:
            raise RuntimeError("no simulated workers registered")
        self._kernel.run_for(seconds)

    def shutdown(self) -> None:
        for worker_id in list(self._workers):
            self.remove_worker(worker_id)

    @property
    def workers(self) -> dict[str, Scheduler]:
        return dict(self._workers)
