"""Mixed-batch tour order dispatch subsystem (混批排单).

Public entry points::

    from estate_tour_rank.tour_batch_dispatch import TourBatchDispatchService
    from estate_tour_rank.tour_batch_dispatch.contracts import (
        BatchDispatchReport, OrderDispatchResult, DispatchStatus,
    )
"""

from __future__ import annotations

from estate_tour_rank.tour_batch_dispatch.batch_document import (
    generate_batch_document,
    generate_listing,
    parse_batch_document,
)
from estate_tour_rank.tour_batch_dispatch.batch_engine import TourBatchDispatchService
from estate_tour_rank.tour_batch_dispatch.contracts import (
    BatchDispatchError,
    BatchDispatchReport,
    BatchOrderSpec,
    DispatchReason,
    DispatchStatus,
    OrderDispatchResult,
    QuotaUsage,
)
from estate_tour_rank.tour_batch_dispatch.dispatch_ledger import BatchLedgerSession, DispatchLedger
from estate_tour_rank.tour_batch_dispatch.quota_policy import QuotaPolicy, quota_usage_from_ranking
from estate_tour_rank.tour_batch_dispatch.service import (
    BatchDispatchService,
    MixedBatchDispatchService,
    dispatch_mixed_batch,
    dispatch_orders,
)

# Natural alias for callers that think of the component as a "mixed batch dispatcher".
MixedBatchDispatcher = TourBatchDispatchService

__all__ = [
    "TourBatchDispatchService",
    "MixedBatchDispatcher",
    "MixedBatchDispatchService",
    "BatchDispatchService",
    "dispatch_mixed_batch",
    "dispatch_orders",
    "BatchDispatchError",
    "BatchDispatchReport",
    "BatchOrderSpec",
    "DispatchReason",
    "DispatchStatus",
    "OrderDispatchResult",
    "QuotaUsage",
    "DispatchLedger",
    "BatchLedgerSession",
    "QuotaPolicy",
    "quota_usage_from_ranking",
    "parse_batch_document",
    "generate_batch_document",
    "generate_listing",
]
