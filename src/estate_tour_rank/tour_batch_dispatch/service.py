"""Public service facade for the mixed-batch tour dispatch subsystem.

The canonical implementation lives in :mod:`estate_tour_rank.tour_batch_dispatch.batch_engine`;
this module follows the repository convention where each of the eight subsystems
exposes its public service through ``service.py``.
"""

from __future__ import annotations

from typing import Any

from estate_tour_rank.tour_batch_dispatch.batch_engine import MAX_FENCE_ATTEMPTS, TourBatchDispatchService

# Descriptive aliases for callers that name the component after the scenario.
MixedBatchDispatchService = TourBatchDispatchService
BatchDispatchService = TourBatchDispatchService

__all__ = [
    "TourBatchDispatchService",
    "MixedBatchDispatchService",
    "BatchDispatchService",
    "MAX_FENCE_ATTEMPTS",
    "dispatch_mixed_batch",
    "dispatch_orders",
]


def dispatch_mixed_batch(
    orchestrator: Any,
    batch_doc: dict[str, Any],
    *,
    decision_ts: int | None = None,
) -> dict[str, Any]:
    """Module-level functional entry point matching the orchestrator method."""
    return orchestrator.dispatch_mixed_batch(batch_doc, decision_ts=decision_ts)


def dispatch_orders(
    orchestrator: Any,
    orders: list[dict[str, Any]],
    *,
    batch_id: str = "batch-orders",
    strategy_id: str = "urban_buyer_primary",
    decision_ts: int | None = None,
    now_ts: int | None = None,
) -> dict[str, Any]:
    """Convenience entry point that accepts a bare list of order documents.

    Each order may itself carry ``order_id`` / ``store_id`` / ``deadline_ts`` and the
    usual pool fields (``listings``, ``now_ts``, ``slate_size``, ...).
    """
    batch_doc: dict[str, Any] = {
        "batch_id": batch_id,
        "strategy_id": strategy_id,
        "orders": list(orders),
    }
    if now_ts is not None:
        batch_doc["now_ts"] = now_ts
        batch_doc["dispatch_now_ts"] = now_ts
    return orchestrator.dispatch_mixed_batch(batch_doc, decision_ts=decision_ts)
