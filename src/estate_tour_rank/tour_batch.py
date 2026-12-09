"""Short-name alias module for the mixed-batch dispatch subsystem.

The canonical implementation lives in :mod:`estate_tour_rank.tour_batch_dispatch`;
this module provides the shorter ``estate_tour_rank.tour_batch`` import path used by
probes and callers that refer to the feature as "tour batch" (混批排单).
"""

from __future__ import annotations

from estate_tour_rank.mixed_batch import run_mixed_batch
from estate_tour_rank.tour_batch_dispatch import (
    BatchDispatchReport,
    BatchDispatchService,
    DispatchLedger,
    DispatchStatus,
    MixedBatchDispatcher,
    MixedBatchDispatchService,
    OrderDispatchResult,
    TourBatchDispatchService,
    generate_batch_document,
    parse_batch_document,
)

# Engine aliases for callers that use the "engine/scheduler" vocabulary.
MixedBatchEngine = TourBatchDispatchService
BatchDispatchEngine = TourBatchDispatchService
TourBatchEngine = TourBatchDispatchService

__all__ = [
    "TourBatchDispatchService",
    "TourBatchEngine",
    "MixedBatchDispatcher",
    "MixedBatchDispatchService",
    "MixedBatchEngine",
    "BatchDispatchService",
    "BatchDispatchEngine",
    "BatchDispatchReport",
    "OrderDispatchResult",
    "DispatchStatus",
    "DispatchLedger",
    "generate_batch_document",
    "parse_batch_document",
    "run_mixed_batch",
]
