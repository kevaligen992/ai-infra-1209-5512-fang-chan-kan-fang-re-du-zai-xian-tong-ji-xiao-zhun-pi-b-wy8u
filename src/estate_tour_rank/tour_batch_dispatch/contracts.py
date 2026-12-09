"""Mixed-batch tour order dispatch contracts.

A *mixed batch* (混批) interleaves many independent viewing orders (带看单), possibly
arriving out of order with empty placeholder slots (乱序混批夹空位).  Every order is
ranked through the exact same end-to-end pipeline as a standalone
``EstateTourOrchestrator.sort_listings_pool`` call, so its scores and ranking are
invariant to batch position, shuffling and neighbouring orders.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from estate_tour_rank.core.tour_persistence import EstateRankException


class BatchDispatchError(EstateRankException):
    """Raised when a mixed-batch document or order payload is invalid."""


# --- Dispatch decision statuses -------------------------------------------------

class DispatchStatus:
    DISPATCHED = "dispatched"
    """Order passed the deadline / revision-fence / quota gates and was ledgered."""

    IDEMPOTENT_REPLAY = "idempotent_replay"
    """A retry of an already ledgered order; the original ledger row was returned."""

    EXPIRED_DEADLINE = "expired_deadline"
    """The order's dispatch deadline had already passed at decision time."""

    QUOTA_DISABLED = "rejected_quota_disabled"
    """The slate consumes a quota line that is disabled (e.g. after strategy rollback)."""

    STRATEGY_CHANGING = "held_strategy_changing"
    """Strategy kept changing under the order; no definitive ledger row was written."""

    INVALID_ORDER = "invalid_order"
    """The order payload failed schema validation."""

    EMPTY_SLOT = "empty_slot"
    """Placeholder gap in the shuffled batch; no order to process."""

    TERMINAL_STATUSES = frozenset({DISPATCHED, IDEMPOTENT_REPLAY, EXPIRED_DEADLINE, QUOTA_DISABLED})
    BOOKED_STATUSES = frozenset({DISPATCHED, IDEMPOTENT_REPLAY})


# Reason codes carried on every decision so callers can decide what to resend.
class DispatchReason:
    OK = "ok"
    RETRY_REPLAY = "timeout_retry_idempotent_replay"
    DEADLINE_PASSED = "dispatch_deadline_passed"
    DISABLED_QUOTA = "disabled_quota_line"
    STRATEGY_FENCE_RETRY_EXHAUSTED = "strategy_revision_changing"
    INVALID_PAYLOAD = "invalid_order_payload"
    EMPTY_PLACEHOLDER = "empty_batch_slot"


@dataclass(frozen=True)
class BatchOrderSpec:
    """One normalized viewing order inside a mixed batch."""

    order_id: str
    input_index: int
    pool_doc: dict[str, Any]
    store_id: str = "store_default"
    batch_id: str = "batch_default"
    strategy_id: str = "urban_buyer_primary"
    deadline_ts: int | None = None
    deadline_offset_s: int | None = None
    order_now_ts: int = 0
    is_empty: bool = False
    empty_marker: bool = False
    explicit_quota_usage: tuple["QuotaUsage", ...] = ()
    quota_overrides: dict[str, bool] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def trace_req_id(self) -> str:
        return str(self.pool_doc.get("trace_req_id") or self.order_id)

    def effective_deadline_ts(self) -> int | None:
        if self.deadline_ts is not None:
            return int(self.deadline_ts)
        if self.deadline_offset_s is not None and self.order_now_ts:
            return int(self.order_now_ts) + int(self.deadline_offset_s)
        return None


@dataclass(frozen=True)
class QuotaUsage:
    """One quota line consumed by an order's final slate."""

    quota_key: str
    units: int
    quota_scope: str = "submarket"

    def to_dict(self) -> dict[str, Any]:
        return {"quota_key": self.quota_key, "units": int(self.units), "quota_scope": self.quota_scope}


@dataclass(frozen=True)
class OrderDispatchResult:
    """Per-order decision returned by the mixed-batch dispatcher."""

    order_id: str
    input_index: int
    status: str
    reason_code: str = DispatchReason.OK
    store_id: str = "store_default"
    batch_id: str = "batch_default"
    strategy_id: str = "urban_buyer_primary"
    revision_no: int | None = None
    config_hash: str = ""
    decision_ts: int = 0
    deadline_ts: int | None = None
    idempotent_replay: bool = False
    ranking: dict[str, Any] = field(default_factory=dict)
    quota_usage: list[dict[str, Any]] = field(default_factory=list)
    disabled_quota_keys: list[str] = field(default_factory=list)
    quota_ledger_ids: list[int] = field(default_factory=list)
    trace_id: int | None = None
    elapsed_ms: float = 0.0
    attempts: int = 1
    error: str = ""

    @property
    def dispatched(self) -> bool:
        return self.status in DispatchStatus.BOOKED_STATUSES

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "input_index": self.input_index,
            "status": self.status,
            "reason_code": self.reason_code,
            "store_id": self.store_id,
            "batch_id": self.batch_id,
            "strategy_id": self.strategy_id,
            "revision_no": self.revision_no,
            "config_hash": self.config_hash,
            "decision_ts": self.decision_ts,
            "deadline_ts": self.deadline_ts,
            "idempotent_replay": self.idempotent_replay,
            "ranking": self.ranking,
            "quota_usage": list(self.quota_usage),
            "disabled_quota_keys": list(self.disabled_quota_keys),
            "quota_ledger_ids": list(self.quota_ledger_ids),
            "trace_id": self.trace_id,
            "elapsed_ms": round(self.elapsed_ms, 4),
            "attempts": self.attempts,
            "error": self.error,
            "dispatched": self.dispatched,
        }


@dataclass(frozen=True)
class BatchDispatchReport:
    """Aggregate result of one mixed-batch dispatch run."""

    batch_id: str
    strategy_id: str
    total_slots: int
    order_count: int
    empty_slot_count: int
    results: list[OrderDispatchResult]
    started_ts: int
    finished_ts: int
    elapsed_ms: float
    decision_ts: int
    counts: dict[str, int] = field(default_factory=dict)
    quota_entries_written: int = 0
    ledger_order_rows: int = 0
    sequential_elapsed_ms: float | None = None
    time_ratio: float | None = None
    peak_tracemalloc_bytes: int | None = None
    peak_rss_bytes: int | None = None
    time_budget_limit: float = 0.70
    memory_budget_bytes: int = 16 * 1024 * 1024

    @property
    def within_time_budget(self) -> bool | None:
        if self.time_ratio is None:
            return None
        return self.time_ratio <= self.time_budget_limit + 1e-9

    @property
    def within_memory_budget(self) -> bool | None:
        if self.peak_tracemalloc_bytes is None:
            return None
        return self.peak_tracemalloc_bytes <= self.memory_budget_bytes

    def to_dict(self) -> dict[str, Any]:
        def ids_for(status: str) -> list[str]:
            return [r.order_id for r in self.results if r.status == status]

        dispatched_ids = [
            r.order_id for r in self.results
            if r.status in (DispatchStatus.DISPATCHED, DispatchStatus.IDEMPOTENT_REPLAY)
        ]
        return {
            "batch_id": self.batch_id,
            "strategy_id": self.strategy_id,
            "total_slots": self.total_slots,
            "order_count": self.order_count,
            "empty_slot_count": self.empty_slot_count,
            "started_ts": self.started_ts,
            "finished_ts": self.finished_ts,
            "elapsed_ms": round(self.elapsed_ms, 4),
            "decision_ts": self.decision_ts,
            "counts": dict(self.counts),
            "dispatchable_order_ids": dispatched_ids,
            "dispatched_order_ids": ids_for(DispatchStatus.DISPATCHED),
            "idempotent_replay_order_ids": ids_for(DispatchStatus.IDEMPOTENT_REPLAY),
            "expired_order_ids": ids_for(DispatchStatus.EXPIRED_DEADLINE),
            "quota_disabled_order_ids": ids_for(DispatchStatus.QUOTA_DISABLED),
            "held_order_ids": ids_for(DispatchStatus.STRATEGY_CHANGING),
            "invalid_order_ids": ids_for(DispatchStatus.INVALID_ORDER),
            "empty_slot_ids": ids_for(DispatchStatus.EMPTY_SLOT),
            "quota_entries_written": self.quota_entries_written,
            "ledger_order_rows": self.ledger_order_rows,
            "sequential_elapsed_ms": (
                round(self.sequential_elapsed_ms, 4) if self.sequential_elapsed_ms is not None else None
            ),
            "time_ratio": round(self.time_ratio, 6) if self.time_ratio is not None else None,
            "time_budget_limit": self.time_budget_limit,
            "within_time_budget": self.within_time_budget,
            "peak_tracemalloc_bytes": self.peak_tracemalloc_bytes,
            "peak_tracemalloc_kb": (
                round(self.peak_tracemalloc_bytes / 1024.0, 2)
                if self.peak_tracemalloc_bytes is not None
                else None
            ),
            "peak_tracemalloc_mb": (
                round(self.peak_tracemalloc_bytes / 1024.0 / 1024.0, 3)
                if self.peak_tracemalloc_bytes is not None
                else None
            ),
            "peak_rss_bytes": self.peak_rss_bytes,
            "memory_budget_bytes": self.memory_budget_bytes,
            "within_memory_budget": self.within_memory_budget,
            "results": [r.to_dict() for r in self.results],
        }
