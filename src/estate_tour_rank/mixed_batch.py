"""Convenience alias module for the mixed-batch dispatch subsystem.

Some callers / probes prefer the short path
``from estate_tour_rank.mixed_batch import MixedBatchDispatcher, run_mixed_batch``.
Everything here is re-exported from :mod:`estate_tour_rank.tour_batch_dispatch`.
"""

from __future__ import annotations

from typing import Any

from estate_tour_rank.tour_batch_dispatch import (
    BatchDispatchReport,
    DispatchLedger,
    DispatchStatus,
    MixedBatchDispatcher,
    OrderDispatchResult,
    TourBatchDispatchService,
    generate_batch_document,
    parse_batch_document,
)

__all__ = [
    "MixedBatchDispatcher",
    "TourBatchDispatchService",
    "BatchDispatchReport",
    "OrderDispatchResult",
    "DispatchStatus",
    "DispatchLedger",
    "generate_batch_document",
    "parse_batch_document",
    "run_mixed_batch",
]


def run_mixed_batch(orchestrator: Any, batch_doc: dict[str, Any] | list[dict[str, Any]], *, decision_ts: int | None = None) -> dict[str, Any]:
    """Functional entry point: dispatch a batch document (or bare order list)."""
    if isinstance(batch_doc, list):
        return orchestrator.dispatch_orders(batch_doc, decision_ts=decision_ts)
    return orchestrator.dispatch_mixed_batch(batch_doc, decision_ts=decision_ts)
