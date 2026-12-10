"""Core domain model and trigger math.

All data carried across worker boundaries is plain, immutable data so the
metadata store can reason about it without touching worker-local state.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class ScheduleState(str, Enum):
    ACTIVE = "active"
    DISABLED = "disabled"
    CANCELLED = "cancelled"


class ExecStatus(str, Enum):
    CLAIMED = "claimed"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    DEADLETTER = "deadletter"


class FencingViolation(Exception):
    """Raised when an expired lease or superseded epoch touches a resource."""


class TriggerSpec:
    """Deterministic trigger arithmetic.

    Two concrete flavors are supported: fixed interval schedules and minute
    aligned cron-like schedules.  Both expose :meth:`next_after`, which is
    pure: the same (spec, timestamp) pair always yields the same trigger,
    independently of which worker evaluates it.
    """

    def next_after(self, after_ts: float) -> float:
        raise NotImplementedError


@dataclass(frozen=True)
class IntervalSpec(TriggerSpec):
    """Triggers at ``anchor + k * period_seconds``."""

    period_seconds: float
    anchor: float = 0.0

    def __post_init__(self) -> None:
        if self.period_seconds <= 0:
            raise ValueError("period_seconds must be positive")

    def next_after(self, after_ts: float) -> float:
        periods = int((after_ts - self.anchor) // self.period_seconds)
        candidate = self.anchor + periods * self.period_seconds
        while candidate <= after_ts:
            candidate += self.period_seconds
        return candidate


@dataclass(frozen=True)
class CronMinuteSpec(TriggerSpec):
    """Minute-cron expression restricted to ``*/m`` and explicit minute sets.

    ``minute_offsets`` holds minute-of-hour values in sorted order.
    """

    minute_offsets: tuple[int, ...]

    def __post_init__(self) -> None:
        if not self.minute_offsets:
            raise ValueError("at least one minute offset is required")
        if any(not 0 <= m < 60 for m in self.minute_offsets):
            raise ValueError("minute offsets must be within [0, 60)")

    @classmethod
    def every(cls, step_minutes: int) -> "CronMinuteSpec":
        if not 0 < step_minutes <= 60 or 60 % step_minutes != 0:
            raise ValueError("step_minutes must divide 60")
        return cls(tuple(range(0, 60, step_minutes)))

    def next_after(self, after_ts: float) -> float:
        minute = 60
        base_minute = int(after_ts // 60)
        hour_minute = base_minute % 60
        for offset in self.minute_offsets:
            if offset > hour_minute:
                minute = offset
                break
        target_minute = base_minute + (minute - hour_minute)
        return float(target_minute * 60)


@dataclass(frozen=True)
class Schedule:
    schedule_id: str
    spec: TriggerSpec
    priority: int = 0
    state: ScheduleState = ScheduleState.ACTIVE
    generation: int = 1
    """Generation bumps on every config write, including rollbacks.

    Trigger identities embed the generation so a recreated schedule can never
    reuse execution records or catch-up entries from a previous incarnation.
    """

    @property
    def key(self) -> str:
        return f"{self.schedule_id}#gen{self.generation}"


@dataclass(frozen=True)
class Trigger:
    """A single planned time point.  This is the global unit of uniqueness."""

    schedule_id: str
    generation: int
    planned_at: float
    catch_up: bool = False

    @property
    def exec_key(self) -> str:
        return f"{self.schedule_id}#gen{self.generation}@{self.planned_at}"


@dataclass(frozen=True)
class Lease:
    shard_id: int
    owner: str
    epoch: int
    token: int
    """Monotonic fencing token issued by the metadata store."""
    acquired_at: float
    expires_at: float

    def valid_at(self, now: float) -> bool:
        return now < self.expires_at


@dataclass
class ExecRecord:
    trigger: Trigger
    owner: str
    token: int
    status: ExecStatus
    attempt: int = 0
    result: Any = None
    updated_at: float = 0.0


@dataclass
class CatchUpEntry:
    trigger: Trigger
    priority: int
    enqueued_at: float
    age_boost: int = 0

    @property
    def effective_priority(self) -> int:
        # Aging lifts long-waiting entries above fresh high-priority ones.
        return self.priority + self.age_boost


@dataclass
class DeadLetter:
    trigger: Trigger
    reason: str
    at: float
