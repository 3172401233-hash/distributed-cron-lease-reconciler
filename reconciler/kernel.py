"""Deterministic simulation kernel.

Re-exports :class:`~reconciler.clock.SimClock` and drives scheduler ticks on
virtual timers, so failover timing, clock adjustments and jitter can be
asserted exactly without real sleeps or flaky tests.
"""

from __future__ import annotations

from reconciler.clock import SimClock

__all__ = ["SimClock", "SimKernel"]


class SimKernel:
    def __init__(self, clock: SimClock, step: float = 0.05) -> None:
        if step <= 0:
            raise ValueError("step must be positive")
        self.clock = clock
        self.step = step
        self._schedulers = []

    def add_scheduler(self, scheduler) -> None:
        self._schedulers.append(scheduler)
        self._schedule_tick(scheduler)

    def _schedule_tick(self, scheduler) -> None:
        self.clock.schedule(
            scheduler.config.tick_seconds, lambda: self._fire(scheduler)
        )

    def _fire(self, scheduler) -> None:
        scheduler.tick()
        self._schedule_tick(scheduler)

    def run_for(self, seconds: float) -> None:
        remaining = seconds
        while remaining > 0:
            chunk = min(self.step, remaining)
            self.clock.advance(chunk)
            remaining -= chunk
