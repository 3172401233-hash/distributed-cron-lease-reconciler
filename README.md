# distributed-cron-lease-reconciler

Starting snapshot for the distributed cron lease task.

## Overview

A distributed cron scheduler where every planned trigger has exactly one
authoritative executor, even during rolling updates, failovers and wall-clock
adjustments.  Authority is carried by leases with monotonic fencing tokens;
external side effects are fenced and idempotent, and missed triggers are
reconciled into a bounded, fair catch-up queue instead of being skipped.

See [DESIGN.md](DESIGN.md) for the full fault-to-mechanism mapping, invariants
and capacity analysis.

## Quickstart

```python
from reconciler import (
    IntervalSpec, ReconcilerCluster, Schedule, SimClock, SchedulerConfig,
)

clock = SimClock(0.0)
config = SchedulerConfig(tick_seconds=0.25, lease_ttl_seconds=9.0)
cluster = ReconcilerCluster(clock, shard_count=4, scheduler_config=config)

cluster.deploy([
    Schedule("reports", IntervalSpec(60.0), priority=10, generation=1),
])
cluster.add_worker("worker-a", {
    "reports": lambda trigger: {"planned_at": trigger.planned_at},
})
cluster.simulate(300.0)
print(cluster.store.memory_stats())
```

For a live process use `RealClock` and register workers with
`simulate=False`; each worker then runs its own daemon thread.

## Tests

```bash
python3 -m unittest discover -s tests -v
```

The suite uses only the standard library and runs in about a second.
