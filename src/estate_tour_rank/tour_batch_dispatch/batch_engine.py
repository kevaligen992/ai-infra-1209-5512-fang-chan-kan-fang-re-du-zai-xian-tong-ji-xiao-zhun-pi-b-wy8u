"""Mixed-batch tour order dispatch engine.

The engine is the eighth subsystem of ``estate_tour_rank``.  It processes a batch of
independent viewing orders whose slots may be shuffled and interspersed with empty
placeholders.  Guarantees:

1. **Per-order equivalence** — every order is ranked with the orchestrator's exact
   standalone pipeline (``EstateTourOrchestrator.rank_pool_document``) under one
   strategy snapshot; no cross-order mutable state touches scores or ranks.
2. **Rollback fence + disabled-quota gate** — booking re-reads the current strategy
   inside an ``IMMEDIATE`` transaction; a concurrent revision change triggers a
   re-rank under the live strategy, and quota lines that are disabled (by rollback,
   switch or batch override) are rejected *before* any quota ledger row is written.
3. **Deadline admission** — orders past their store dispatch deadline are decided
   immediately as ``expired_deadline``; the batch never blocks waiting for strategy
   recovery, so other stores' deadlines are not missed.
4. **Idempotent retries** — ``order_id`` is the ledger primary key; a timeout retry
   returns the original decision/ranking and adds no ledger or quota rows.
5. **Throughput / memory** — one strategy snapshot and one reused WAL connection per
   batch, incremental per-order processing and compact JSON blobs keep the 100-order
   path well under the sequential-time and 16 MiB working-set budgets.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from typing import Any, Callable

from estate_tour_rank.tour_batch_dispatch.batch_document import parse_batch_document
from estate_tour_rank.tour_batch_dispatch.contracts import (
    BatchDispatchReport,
    BatchOrderSpec,
    DispatchReason,
    DispatchStatus,
    OrderDispatchResult,
)
from estate_tour_rank.tour_batch_dispatch.dispatch_ledger import BookOutcome, DispatchLedger
from estate_tour_rank.tour_batch_dispatch.quota_policy import quota_usage_from_ranking
from estate_tour_rank.tour_strategy_registry.contracts import TourStrategyBundle

MAX_FENCE_ATTEMPTS = 4


class TourBatchDispatchService:
    """Public service for peak-hour mixed-batch tour order dispatch."""

    def __init__(self, orchestrator: Any) -> None:
        self.orchestrator = orchestrator
        self.ledger = DispatchLedger(orchestrator.bridge)

    # ------------------------------------------------------------------ public

    def dispatch_batch(
        self,
        batch_doc: dict[str, Any],
        *,
        decision_ts: int | None = None,
        on_result: Callable[[OrderDispatchResult], None] | None = None,
    ) -> BatchDispatchReport:
        started_perf = time.perf_counter()
        started_ts = int(time.time())
        batch_id, strategy_id, batch_now_ts, batch_quota_overrides, specs = parse_batch_document(batch_doc)
        decision_clock = int(
            decision_ts
            if decision_ts is not None
            else (batch_doc.get("dispatch_now_ts") or batch_doc.get("now_ts") or batch_now_ts or started_ts)
        )

        results: list[OrderDispatchResult] = []
        quota_entries_written = 0
        strategy_cache: dict[str, TourStrategyBundle] = {}

        with self.ledger.new_session() as session:
            persisted_status = session.load_quota_status()
            for spec in specs:
                if spec.is_empty:
                    empty_result = OrderDispatchResult(
                        order_id=spec.order_id,
                        input_index=spec.input_index,
                        status=DispatchStatus.EMPTY_SLOT,
                        reason_code=DispatchReason.EMPTY_PLACEHOLDER,
                        store_id=spec.store_id,
                        batch_id=spec.batch_id,
                        strategy_id=spec.strategy_id,
                        decision_ts=decision_clock,
                        deadline_ts=spec.effective_deadline_ts(),
                    )
                    results.append(empty_result)
                    if on_result is not None:
                        on_result(empty_result)
                    continue

                result = self._process_one(
                    spec,
                    session=session,
                    strategy_cache=strategy_cache,
                    decision_clock=decision_clock,
                    batch_quota_overrides=batch_quota_overrides,
                    persisted_status=persisted_status,
                )
                results.append(result)
                # Replays return pre-existing ledger ids; they must not be counted as
                # newly written quota entries (the idempotency invariant).
                if not result.idempotent_replay:
                    quota_entries_written += len(result.quota_ledger_ids)
                if on_result is not None:
                    on_result(result)

        finished_ts = int(time.time())
        elapsed_ms = (time.perf_counter() - started_perf) * 1000.0
        counts = Counter(r.status for r in results)
        order_count = sum(1 for s in specs if not s.is_empty)
        empty_count = sum(1 for s in specs if s.is_empty)
        return BatchDispatchReport(
            batch_id=batch_id,
            strategy_id=strategy_id,
            total_slots=len(specs),
            order_count=order_count,
            empty_slot_count=empty_count,
            results=results,
            started_ts=started_ts,
            finished_ts=finished_ts,
            elapsed_ms=elapsed_ms,
            decision_ts=decision_clock,
            counts=dict(sorted(counts.items())),
            quota_entries_written=quota_entries_written,
            ledger_order_rows=self.ledger.count_orders(),
        )

    def iter_dispatch_batch(
        self,
        batch_doc: dict[str, Any],
        *,
        decision_ts: int | None = None,
    ):
        """Stream per-order decisions one at a time with bounded retained memory.

        Yields :class:`OrderDispatchResult` in document slot order (empty slots yield
        ``empty_slot`` results too).  Use this for very large batches where retaining
        the full report would matter; the ledger session and strategy snapshot are
        shared exactly like :meth:`dispatch_batch`.
        """
        batch_id, strategy_id, batch_now_ts, batch_quota_overrides, specs = parse_batch_document(batch_doc)
        decision_clock = int(
            decision_ts
            if decision_ts is not None
            else (batch_doc.get("dispatch_now_ts") or batch_doc.get("now_ts") or batch_now_ts or int(time.time()))
        )
        strategy_cache: dict[str, TourStrategyBundle] = {}
        with self.ledger.new_session() as session:
            persisted_status = session.load_quota_status()
            for spec in specs:
                if spec.is_empty:
                    yield OrderDispatchResult(
                        order_id=spec.order_id,
                        input_index=spec.input_index,
                        status=DispatchStatus.EMPTY_SLOT,
                        reason_code=DispatchReason.EMPTY_PLACEHOLDER,
                        store_id=spec.store_id,
                        batch_id=spec.batch_id,
                        strategy_id=spec.strategy_id,
                        decision_ts=decision_clock,
                        deadline_ts=spec.effective_deadline_ts(),
                    )
                    continue
                yield self._process_one(
                    spec,
                    session=session,
                    strategy_cache=strategy_cache,
                    decision_clock=decision_clock,
                    batch_quota_overrides=batch_quota_overrides,
                    persisted_status=persisted_status,
                )

    def dispatch_single(self, order_doc: dict[str, Any], *, decision_ts: int | None = None) -> OrderDispatchResult:
        """Dispatch one order through the same machinery (convenience wrapper)."""
        batch_doc = {
            "batch_id": str(order_doc.get("batch_id") or f"single-{order_doc.get('order_id', 'adhoc')}"),
            "strategy_id": str(order_doc.get("strategy_id") or "urban_buyer_primary"),
            "now_ts": order_doc.get("now_ts", 0),
            "dispatch_now_ts": order_doc.get("dispatch_now_ts"),
            "orders": [order_doc],
        }
        report = self.dispatch_batch(batch_doc, decision_ts=decision_ts)
        return next(r for r in report.results if r.status != DispatchStatus.EMPTY_SLOT)

    # Common alternative names for the batch entry point.
    def run_batch(self, batch_doc: dict[str, Any], *, decision_ts: int | None = None,
                  on_result: Callable[[OrderDispatchResult], None] | None = None) -> BatchDispatchReport:
        return self.dispatch_batch(batch_doc, decision_ts=decision_ts, on_result=on_result)

    def process_batch(self, batch_doc: dict[str, Any], *, decision_ts: int | None = None) -> BatchDispatchReport:
        return self.dispatch_batch(batch_doc, decision_ts=decision_ts)

    def get_decision(self, order_id: str) -> OrderDispatchResult | None:
        """Reconstruct the stored decision for an order (used by retry/query APIs)."""
        row = self.ledger.get_order_row(order_id)
        if row is None:
            return None
        return self._result_from_row(row)

    def retry_order(self, order_doc: dict[str, Any], *, decision_ts: int | None = None) -> OrderDispatchResult:
        """Idempotent timeout retry: re-submit the same order document."""
        return self.dispatch_single(order_doc, decision_ts=decision_ts)

    def recent_decisions(self, batch_id: str | None = None, limit: int = 50) -> list[OrderDispatchResult]:
        return [self._result_from_row(row) for row in self.ledger.list_order_rows(batch_id=batch_id, limit=limit)]

    def set_quota_enabled(self, quota_key: str, enabled: bool, reason: str = "") -> None:
        self.ledger.set_quota_enabled(quota_key, enabled, reason=reason)

    def disable_quota(self, quota_key: str, reason: str = "rollback_disabled_quota") -> None:
        self.ledger.disable_quota(quota_key, reason=reason)

    def enable_quota(self, quota_key: str, reason: str = "quota_recovered") -> None:
        self.ledger.enable_quota(quota_key, reason=reason)

    def clear_quota_status(self, quota_key: str | None = None) -> None:
        self.ledger.clear_quota_status(quota_key)

    # ------------------------------------------------------------- internals

    def _bundle(self, strategy_id: str, cache: dict[str, TourStrategyBundle]) -> TourStrategyBundle:
        bundle = cache.get(strategy_id)
        if bundle is None:
            bundle = self.orchestrator.strategy_registry.current_strategy(strategy_id)
            cache[strategy_id] = bundle
        return bundle

    def _process_one(
        self,
        spec: BatchOrderSpec,
        *,
        session: Any,
        strategy_cache: dict[str, TourStrategyBundle],
        decision_clock: int,
        batch_quota_overrides: dict[str, bool] | None,
        persisted_status: dict[str, bool],
    ) -> OrderDispatchResult:
        started_perf = time.perf_counter()
        try:
            bundle = self._bundle(spec.strategy_id, strategy_cache)
            ranking = self.orchestrator.rank_pool_document(spec.pool_doc, bundle, persist_trace=False)
            outcome = session.book(
                spec,
                ranking,
                bundle,
                decision_ts=decision_clock,
                persisted_quota_status=persisted_status,
                batch_quota_overrides=batch_quota_overrides,
                ts_override=decision_clock,
            )
            attempts = 1
            while outcome.kind == "fence_mismatch" and attempts < MAX_FENCE_ATTEMPTS:
                attempts += 1
                bundle = outcome.current_bundle or bundle
                strategy_cache[spec.strategy_id] = bundle
                ranking = self.orchestrator.rank_pool_document(spec.pool_doc, bundle, persist_trace=False)
                outcome = session.book(
                    spec,
                    ranking,
                    bundle,
                    decision_ts=decision_clock,
                    persisted_quota_status=persisted_status,
                    batch_quota_overrides=batch_quota_overrides,
                    ts_override=decision_clock,
                )
            elapsed_ms = (time.perf_counter() - started_perf) * 1000.0
            return self._result_from_outcome(
                spec,
                outcome,
                ranking=ranking,
                decision_clock=decision_clock,
                elapsed_ms=elapsed_ms,
                attempts=attempts,
            )
        except Exception as exc:  # noqa: BLE001 - one bad order must not kill the batch
            elapsed_ms = (time.perf_counter() - started_perf) * 1000.0
            return OrderDispatchResult(
                order_id=spec.order_id,
                input_index=spec.input_index,
                status=DispatchStatus.INVALID_ORDER,
                reason_code=DispatchReason.INVALID_PAYLOAD,
                store_id=spec.store_id,
                batch_id=spec.batch_id,
                strategy_id=spec.strategy_id,
                decision_ts=decision_clock,
                deadline_ts=spec.effective_deadline_ts(),
                elapsed_ms=elapsed_ms,
                error=f"{type(exc).__name__}: {exc}",
            )

    def _result_from_outcome(
        self,
        spec: BatchOrderSpec,
        outcome: BookOutcome,
        *,
        ranking: dict[str, Any],
        decision_clock: int,
        elapsed_ms: float,
        attempts: int,
    ) -> OrderDispatchResult:
        base = dict(
            order_id=spec.order_id,
            input_index=spec.input_index,
            store_id=spec.store_id,
            batch_id=spec.batch_id,
            strategy_id=spec.strategy_id,
            decision_ts=decision_clock,
            deadline_ts=spec.effective_deadline_ts(),
            elapsed_ms=elapsed_ms,
            attempts=attempts,
        )
        if outcome.kind == "replay" and outcome.replay_row is not None:
            return self._replay_result(spec, outcome.replay_row, outcome, decision_clock, elapsed_ms)

        if outcome.kind == "dispatched":
            return OrderDispatchResult(
                **base,
                status=DispatchStatus.DISPATCHED,
                reason_code=DispatchReason.OK,
                revision_no=ranking.get("revision_no"),
                config_hash=str(ranking.get("config_hash") or ""),
                ranking=ranking,
                quota_usage=outcome.quota_usage or quota_usage_from_ranking(ranking, spec.explicit_quota_usage),
                quota_ledger_ids=outcome.quota_ledger_ids,
                trace_id=outcome.trace_id,
            )
        if outcome.kind == "expired":
            return OrderDispatchResult(
                **base,
                status=DispatchStatus.EXPIRED_DEADLINE,
                reason_code=DispatchReason.DEADLINE_PASSED,
                revision_no=ranking.get("revision_no"),
                config_hash=str(ranking.get("config_hash") or ""),
                ranking=ranking,
                trace_id=outcome.trace_id,
            )
        if outcome.kind == "quota_disabled":
            return OrderDispatchResult(
                **base,
                status=DispatchStatus.QUOTA_DISABLED,
                reason_code=DispatchReason.DISABLED_QUOTA,
                revision_no=ranking.get("revision_no"),
                config_hash=str(ranking.get("config_hash") or ""),
                ranking=ranking,
                quota_usage=outcome.quota_usage,
                disabled_quota_keys=outcome.disabled_keys,
                trace_id=outcome.trace_id,
            )
        # fence_mismatch exhausted: the strategy kept moving; decide nothing and let
        # the caller resubmit when the rollback settles (no ledger row was written).
        bundle = outcome.current_bundle
        return OrderDispatchResult(
            **base,
            status=DispatchStatus.STRATEGY_CHANGING,
            reason_code=DispatchReason.STRATEGY_FENCE_RETRY_EXHAUSTED,
            revision_no=(bundle.revision_no if bundle is not None else ranking.get("revision_no")),
            config_hash=(bundle.config_hash if bundle is not None else str(ranking.get("config_hash") or "")),
            ranking=ranking,
            quota_usage=quota_usage_from_ranking(ranking, spec.explicit_quota_usage),
            error="strategy revision changed repeatedly during dispatch",
        )

    def _replay_result(
        self,
        spec: BatchOrderSpec,
        row: dict[str, Any],
        outcome: BookOutcome,
        decision_clock: int,
        elapsed_ms: float,
    ) -> OrderDispatchResult:
        stored_status = str(row.get("status") or DispatchStatus.DISPATCHED)
        is_booked = stored_status in DispatchStatus.BOOKED_STATUSES
        ranking = json.loads(row.get("ranking_blob") or "{}")
        quota_usage = json.loads(row.get("quota_blob") or "[]")
        disabled = json.loads(row.get("disabled_keys_blob") or "[]")
        return OrderDispatchResult(
            order_id=spec.order_id,
            input_index=spec.input_index,
            status=DispatchStatus.IDEMPOTENT_REPLAY if is_booked else stored_status,
            reason_code=(
                DispatchReason.RETRY_REPLAY
                if is_booked
                else str(row.get("reason_code") or DispatchReason.OK)
            ),
            store_id=str(row.get("store_id") or spec.store_id),
            batch_id=str(row.get("batch_id") or spec.batch_id),
            strategy_id=str(row.get("strategy_id") or spec.strategy_id),
            revision_no=row.get("revision_no"),
            config_hash=str(row.get("config_hash") or ""),
            decision_ts=decision_clock,
            deadline_ts=row.get("deadline_ts"),
            idempotent_replay=True,
            ranking=ranking,
            quota_usage=quota_usage,
            disabled_quota_keys=disabled,
            quota_ledger_ids=list(outcome.quota_ledger_ids),
            trace_id=row.get("trace_id"),
            elapsed_ms=elapsed_ms,
            attempts=int(row.get("attempts") or 1),
        )

    def _result_from_row(self, row: dict[str, Any]) -> OrderDispatchResult:
        ranking = json.loads(row.get("ranking_blob") or "{}")
        quota_usage = json.loads(row.get("quota_blob") or "[]")
        disabled = json.loads(row.get("disabled_keys_blob") or "[]")
        quota_ids = [
            int(e["ledger_id"])
            for e in self.ledger.quota_entries(order_id=str(row["order_id"]))
        ]
        stored_status = str(row.get("status") or DispatchStatus.DISPATCHED)
        is_booked = stored_status in DispatchStatus.BOOKED_STATUSES
        return OrderDispatchResult(
            order_id=str(row["order_id"]),
            input_index=-1,
            status=DispatchStatus.IDEMPOTENT_REPLAY if is_booked else stored_status,
            reason_code=str(row.get("reason_code") or DispatchReason.OK),
            store_id=str(row.get("store_id") or "store_default"),
            batch_id=str(row.get("batch_id") or "batch_default"),
            strategy_id=str(row.get("strategy_id") or "urban_buyer_primary"),
            revision_no=row.get("revision_no"),
            config_hash=str(row.get("config_hash") or ""),
            decision_ts=int(row.get("decision_ts") or 0),
            deadline_ts=row.get("deadline_ts"),
            idempotent_replay=True,
            ranking=ranking,
            quota_usage=quota_usage,
            disabled_quota_keys=disabled,
            quota_ledger_ids=quota_ids,
            trace_id=row.get("trace_id"),
            attempts=int(row.get("attempts") or 1),
        )
