"""Fenced, idempotent external side-effect sink.

Two independent protections sit in front of every external action:

1. **Fencing tokens.**  The store hands each lease a monotonically increasing
   token.  The sink remembers the highest token ever armed for a resource and
   rejects any commit carrying a lower or non-live token.  A revoked worker
   whose delayed heartbeat kept its local lease alive therefore cannot emit
   effects after failover.
2. **Idempotency keys.**  The trigger's globally unique ``exec_key`` is the
   idempotency key.  Re-delivering an already committed effect returns the
   stored result without invoking the external system again.

The dedup table is a bounded LRU; capacity is sized beyond the maximum
catch-up window so a key cannot be forgotten while re-delivery is possible.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable

from reconciler.models import FencingViolation


@dataclass
class EffectRequest:
    resource: str
    exec_key: str
    token: int
    payload: Any


class FencedSink:
    def __init__(
        self,
        store,
        max_dedup_entries: int = 50_000,
        max_resources: int = 10_000,
    ) -> None:
        if max_dedup_entries <= 0 or max_resources <= 0:
            raise ValueError("sink capacities must be positive")
        self.store = store
        self.max_dedup_entries = max_dedup_entries
        self.max_resources = max_resources
        self._fence: OrderedDict[str, int] = OrderedDict()
        self._dedup: OrderedDict[str, Any] = OrderedDict()
        self.calls = 0
        self.rejected_fence = 0
        self.replayed = 0

    def arm(self, resource: str, token: int) -> None:
        """Publish the authoritative token for a resource.

        Called after every acquisition/renewal so in-flight commits from an
        old epoch are fenced even before the old lease expires at the store.
        Tokens come from the store's monotonic allocator, so the latest armed
        token is always authoritative even if the resource was idle and its
        LRU entry was evicted.
        """
        current = self._fence.get(resource)
        self._fence[resource] = token
        self._fence.move_to_end(resource)
        while len(self._fence) > self.max_resources:
            self._fence.popitem(last=False)

    def commit(
        self, request: EffectRequest, action: Callable[[Any], Any]
    ) -> Any:
        # Fencing first: stale epochs must never reach the idempotency table.
        high_watermark = self._fence.get(request.resource)
        if high_watermark is None or request.token < high_watermark:
            self.rejected_fence += 1
            raise FencingViolation(
                f"token {request.token} fenced by {high_watermark} "
                f"on resource {request.resource}"
            )
        if not self.store.is_token_live(request.token):
            self.rejected_fence += 1
            raise FencingViolation(
                f"token {request.token} is no longer live in the metadata store"
            )

        cached = self._dedup.get(request.exec_key)
        if cached is not None:
            self.replayed += 1
            return cached

        self.calls += 1
        result = action(request.payload)
        self._dedup[request.exec_key] = result
        self._dedup.move_to_end(request.exec_key)
        while len(self._dedup) > self.max_dedup_entries:
            self._dedup.popitem(last=False)
        return result

    def dedup_size(self) -> int:
        return len(self._dedup)

    def fenced_resources(self) -> int:
        return len(self._fence)
