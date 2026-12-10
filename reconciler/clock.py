"""Clock abstraction.

Lease deadlines and trigger decisions are always evaluated against the same
clock instance.  Tests drive :class:`SimClock` deterministically; production
deploys use :class:`RealClock`.  A simulated clock can jump backwards or
forwards, which lets the test-suite reproduce wall-clock adjustments without
sleeping.
"""

from __future__ import annotations

import time
from typing import Callable, List, Tuple


class SimClock:
    """Deterministic, manually advanced clock.

    Timers registered with :meth:`schedule` fire when :meth:`advance` reaches
    their deadline.  The monotonic counter only moves forward even if the
    wall clock is adjusted backwards, mirroring ``CLOCK_MONOTONIC``.
    """

    def __init__(self, start: float = 0.0) -> None:
        self._now = float(start)
        self._monotonic = 0.0
        self._timers: List[Tuple[float, int, Callable[[], None]]] = []
        self._seq = 0

    def time(self) -> float:
        return self._now

    def monotonic(self) -> float:
        return self._monotonic

    def schedule(self, delay: float, callback: Callable[[], None]) -> None:
        if delay < 0:
            raise ValueError("timer delay must be non-negative")
        self._seq += 1
        self._timers.append((self._now + delay, self._seq, callback))
        self._timers.sort(key=lambda item: (item[0], item[1]))

    def advance(self, delta: float) -> None:
        if delta < 0:
            raise ValueError("time can only advance; use jump() for adjustments")
        target = self._now + delta
        while self._timers and self._timers[0][0] <= target:
            deadline, _, callback = self._timers.pop(0)
            self._monotonic += deadline - self._now
            self._now = deadline
            callback()
        self._monotonic += target - self._now
        self._now = target

    def jump(self, new_time: float) -> None:
        """Apply a wall-clock adjustment (NTP step, manual correction)."""
        self._now = float(new_time)


class RealClock:
    """Clock backed by the OS.  Wall time and monotonic time are distinct."""

    def time(self) -> float:
        return time.time()

    def monotonic(self) -> float:
        return time.monotonic()
