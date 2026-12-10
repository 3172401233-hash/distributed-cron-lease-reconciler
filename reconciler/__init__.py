"""Distributed cron scheduler with lease reconciliation and fenced effects.

The package implements the correctness rules required by the task:

* every planned trigger has exactly one authoritative executor;
* expired leases and superseded epochs cannot commit external side effects;
* already produced results are reused idempotently instead of re-executing;
* missed trigger points are reconciled into an explicit, bounded catch-up
  queue and are never silently skipped;
* catch-up traffic is quota-limited and aged so normal schedules do not
  starve;
* every in-memory structure has a real, enforced capacity.
"""

from reconciler.models import (
    CronMinuteSpec,
    ExecRecord,
    FencingViolation,
    IntervalSpec,
    Lease,
    Schedule,
    ScheduleState,
    Trigger,
)
from reconciler.clock import RealClock, SimClock
from reconciler.store import MetadataStore
from reconciler.effects import FencedSink
from reconciler.scheduler import Scheduler, SchedulerConfig
from reconciler.kernel import SimKernel
from reconciler.runtime import ReconcilerCluster

__all__ = [
    "IntervalSpec",
    "CronMinuteSpec",
    "ExecRecord",
    "FencingViolation",
    "Lease",
    "Schedule",
    "ScheduleState",
    "Trigger",
    "MetadataStore",
    "FencedSink",
    "Scheduler",
    "SchedulerConfig",
    "SimClock",
    "SimKernel",
    "RealClock",
    "ReconcilerCluster",
]
