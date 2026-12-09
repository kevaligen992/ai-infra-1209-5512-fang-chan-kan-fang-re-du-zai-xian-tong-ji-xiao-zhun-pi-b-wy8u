"""SQLite WAL ledger for mixed-batch tour dispatch.

Two ledgers are maintained in the same WAL database as the ranking trace ledger:

* ``tour_dispatch_orders`` — one authoritative row per ``order_id`` (the 台账 of
  dispatched / terminally decided viewing orders).  The primary key makes timeout
  retries idempotent: a replay returns the original row and writes nothing.
* ``tour_dispatch_quota_ledger`` — one row per ``(order_id, quota_key)`` quota
  consumption event.  Disabled quota lines are never inserted here.

The per-order booking runs in ``BEGIN IMMEDIATE`` and re-reads the current strategy
revision inside the same transaction, so a concurrent rollback is fenced atomically
with the quota admission decision.
"""

from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from estate_tour_rank.core.tour_persistence import TourSqliteBridge, open_tour_db, run_immediate_tx
from estate_tour_rank.tour_strategy_registry.contracts import TourStrategyBundle
from estate_tour_rank.tour_strategy_registry.strategy_vault import TourStrategyVault
from estate_tour_rank.tour_batch_dispatch.contracts import BatchOrderSpec


@dataclass
class BookOutcome:
    kind: str  # replay | fence_mismatch | expired | quota_disabled | dispatched
    order_id: str
    replay_row: dict[str, Any] | None = None
    current_bundle: TourStrategyBundle | None = None
    trace_id: int | None = None
    quota_ledger_ids: list[int] = field(default_factory=list)
    quota_usage: list[dict[str, Any]] = field(default_factory=list)
    disabled_keys: list[str] = field(default_factory=list)
    attempts: int = 1


class DispatchLedger:
    """Schema bootstrap and administrative/read access to the dispatch ledger."""

    def __init__(self, bridge: TourSqliteBridge) -> None:
        self.bridge = bridge
        self.db_file = Path(bridge.db_file)
        run_immediate_tx(self.db_file, self._create_schema)

    @staticmethod
    def _create_schema(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tour_dispatch_orders (
                order_id TEXT PRIMARY KEY,
                batch_id TEXT NOT NULL,
                store_id TEXT NOT NULL DEFAULT '',
                strategy_id TEXT NOT NULL,
                revision_no INTEGER,
                config_hash TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                reason_code TEXT NOT NULL DEFAULT '',
                deadline_ts INTEGER,
                decision_ts INTEGER NOT NULL,
                payload_hash TEXT NOT NULL DEFAULT '',
                ranking_blob TEXT NOT NULL DEFAULT '{}',
                quota_blob TEXT NOT NULL DEFAULT '[]',
                disabled_keys_blob TEXT NOT NULL DEFAULT '[]',
                trace_id INTEGER,
                attempts INTEGER NOT NULL DEFAULT 1,
                created_ts INTEGER NOT NULL,
                updated_ts INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tour_dispatch_quota_ledger (
                ledger_id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_id TEXT NOT NULL,
                batch_id TEXT NOT NULL,
                quota_scope TEXT NOT NULL DEFAULT 'submarket',
                quota_key TEXT NOT NULL,
                units INTEGER NOT NULL,
                revision_no INTEGER,
                config_hash TEXT NOT NULL DEFAULT '',
                entry_status TEXT NOT NULL DEFAULT 'booked',
                created_ts INTEGER NOT NULL,
                UNIQUE(order_id, quota_scope, quota_key)
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_dispatch_quota_key ON tour_dispatch_quota_ledger(quota_key)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tour_quota_status (
                quota_key TEXT PRIMARY KEY,
                enabled INTEGER NOT NULL DEFAULT 1,
                reason TEXT NOT NULL DEFAULT '',
                updated_ts INTEGER NOT NULL
            )
            """
        )
        # Compatibility views so the 台账 is reachable under the natural ledger names.
        conn.execute("CREATE VIEW IF NOT EXISTS tour_dispatch_ledger AS SELECT * FROM tour_dispatch_orders")
        conn.execute("CREATE VIEW IF NOT EXISTS tour_batch_orders AS SELECT * FROM tour_dispatch_orders")

    # --- reads -----------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        return open_tour_db(self.db_file)

    def get_order_row(self, order_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM tour_dispatch_orders WHERE order_id = ?", (order_id,)
            ).fetchone()
            return dict(row) if row is not None else None
        finally:
            conn.close()

    def list_order_rows(self, batch_id: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if batch_id is None:
                rows = conn.execute(
                    "SELECT * FROM tour_dispatch_orders ORDER BY created_ts DESC, order_id LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM tour_dispatch_orders WHERE batch_id = ? ORDER BY created_ts ASC, order_id LIMIT ?",
                    (batch_id, max(1, int(limit))),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def count_orders(self, status: str | None = None) -> int:
        conn = self._connect()
        try:
            if status is None:
                row = conn.execute("SELECT COUNT(*) AS c FROM tour_dispatch_orders").fetchone()
            else:
                row = conn.execute(
                    "SELECT COUNT(*) AS c FROM tour_dispatch_orders WHERE status = ?", (status,)
                ).fetchone()
            return int(row["c"])
        finally:
            conn.close()

    def count_quota_entries(self, quota_key: str | None = None, entry_status: str = "booked") -> int:
        conn = self._connect()
        try:
            if quota_key is None:
                row = conn.execute(
                    "SELECT COUNT(*) AS c FROM tour_dispatch_quota_ledger WHERE entry_status = ?",
                    (entry_status,),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT COUNT(*) AS c FROM tour_dispatch_quota_ledger WHERE quota_key = ? AND entry_status = ?",
                    (quota_key, entry_status),
                ).fetchone()
            return int(row["c"])
        finally:
            conn.close()

    def quota_entries(self, order_id: str | None = None) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if order_id is None:
                rows = conn.execute(
                    "SELECT * FROM tour_dispatch_quota_ledger ORDER BY ledger_id"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM tour_dispatch_quota_ledger WHERE order_id = ? ORDER BY ledger_id",
                    (order_id,),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def quota_status_map(self) -> dict[str, bool]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT quota_key, enabled FROM tour_quota_status").fetchall()
            return {str(r["quota_key"]): bool(int(r["enabled"])) for r in rows}
        finally:
            conn.close()

    # --- quota switch administration ------------------------------------------

    def set_quota_enabled(
        self, quota_key: str, enabled: bool, reason: str = "", ts_override: int | None = None
    ) -> None:
        ts_val = int(time.time()) if ts_override is None else int(ts_override)

        def _tx(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO tour_quota_status (quota_key, enabled, reason, updated_ts)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(quota_key) DO UPDATE SET enabled = excluded.enabled,
                    reason = excluded.reason, updated_ts = excluded.updated_ts
                """,
                (str(quota_key), 1 if enabled else 0, str(reason), ts_val),
            )

        run_immediate_tx(self.db_file, _tx)

    def disable_quota(self, quota_key: str, reason: str = "manual_disable") -> None:
        self.set_quota_enabled(quota_key, False, reason=reason)

    def enable_quota(self, quota_key: str, reason: str = "manual_enable") -> None:
        self.set_quota_enabled(quota_key, True, reason=reason)

    def clear_quota_status(self, quota_key: str | None = None) -> None:
        """Remove operational switch rows (fall back to strategy-defined policy)."""

        def _tx(conn: sqlite3.Connection) -> None:
            if quota_key is None:
                conn.execute("DELETE FROM tour_quota_status")
            else:
                conn.execute("DELETE FROM tour_quota_status WHERE quota_key = ?", (str(quota_key),))

        run_immediate_tx(self.db_file, _tx)

    def new_session(self) -> "BatchLedgerSession":
        return BatchLedgerSession(self.db_file)


def _trace_blob_from_ranking(ranking: dict[str, Any]) -> tuple[dict[str, Any], list[str], str]:
    report = ranking.get("eval_report") or {}
    metrics = {
        key: report.get(key)
        for key in (
            "hit_rate_at_k",
            "ndcg_at_k",
            "mrr",
            "compound_diversity_ratio",
            "slate_count",
            "vetoed_count",
            "ood_flagged_count",
            "empty_label_count",
        )
    }
    slate_ids = [str(item.get("listing_id")) for item in ranking.get("ranked_slate", [])]
    eval_status = str(report.get("eval_status") or "OK")
    return metrics, slate_ids, eval_status


class BatchLedgerSession:
    """One long-lived WAL connection for a whole mixed-batch run.

    Reusing the connection avoids the per-order open/close cost that dominates the
    standalone per-order path; each order still gets its own ``IMMEDIATE``
    transaction so the rollback fence and quota gate are atomic.
    """

    def __init__(self, db_file: Path | str) -> None:
        self.db_file = Path(db_file)
        self.conn = open_tour_db(self.db_file)
        self._closed = False

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.conn.close()

    def __enter__(self) -> "BatchLedgerSession":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def load_quota_status(self) -> dict[str, bool]:
        rows = self.conn.execute("SELECT quota_key, enabled FROM tour_quota_status").fetchall()
        return {str(r["quota_key"]): bool(int(r["enabled"])) for r in rows}

    def _load_quota_status_tx(self) -> dict[str, bool]:
        # Read inside the IMMEDIATE transaction so a switch racing the batch is fenced
        # by the same write lock as the quota booking decision.
        rows = self.conn.execute("SELECT quota_key, enabled FROM tour_quota_status").fetchall()
        return {str(r["quota_key"]): bool(int(r["enabled"])) for r in rows}

    def _insert_trace_row(self, ranking: dict[str, Any], ts_val: int) -> int:
        metrics, slate_ids, eval_status = _trace_blob_from_ranking(ranking)
        cur = self.conn.execute(
            """
            INSERT INTO estate_rank_traces (
                trace_req_id, strategy_id, revision_no, config_hash, eval_status,
                metrics_blob, slate_ids_blob, logged_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(ranking.get("trace_req_id") or "batch-trace"),
                str(ranking.get("strategy_id") or "urban_buyer_primary"),
                int(ranking["revision_no"]) if ranking.get("revision_no") is not None else None,
                str(ranking.get("config_hash") or ""),
                eval_status,
                json.dumps(metrics, sort_keys=True, ensure_ascii=False),
                json.dumps(slate_ids, ensure_ascii=False),
                ts_val,
            ),
        )
        return int(cur.lastrowid or 0)

    def _insert_order_row(
        self,
        spec: BatchOrderSpec,
        *,
        status: str,
        reason_code: str,
        decision_ts: int,
        ranking: dict[str, Any],
        quota_usage: list[dict[str, Any]],
        disabled_keys: list[str],
        trace_id: int | None,
        ts_val: int,
        attempts: int = 1,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO tour_dispatch_orders (
                order_id, batch_id, store_id, strategy_id, revision_no, config_hash,
                status, reason_code, deadline_ts, decision_ts, payload_hash,
                ranking_blob, quota_blob, disabled_keys_blob, trace_id, attempts,
                created_ts, updated_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                spec.order_id,
                spec.batch_id,
                spec.store_id,
                spec.strategy_id,
                ranking.get("revision_no"),
                str(ranking.get("config_hash") or ""),
                status,
                reason_code,
                spec.effective_deadline_ts(),
                int(decision_ts),
                digest_ranking(ranking),
                json.dumps(ranking, sort_keys=True, ensure_ascii=False, default=str),
                json.dumps(quota_usage, sort_keys=True, ensure_ascii=False),
                json.dumps(disabled_keys, sort_keys=True, ensure_ascii=False),
                trace_id,
                attempts,
                ts_val,
                ts_val,
            ),
        )

    def book(
        self,
        spec: BatchOrderSpec,
        ranking: dict[str, Any],
        bundle: TourStrategyBundle,
        *,
        decision_ts: int,
        persisted_quota_status: dict[str, bool] | None = None,
        batch_quota_overrides: dict[str, bool] | None = None,
        ts_override: int | None = None,
    ) -> BookOutcome:
        """Atomically idempotency-check, fence on the live strategy, gate quota and book."""
        from estate_tour_rank.tour_batch_dispatch.quota_policy import (
            QuotaPolicy,
            quota_usage_from_ranking,
        )

        ts_val = int(time.time()) if ts_override is None else int(ts_override)
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self.conn.execute(
                "SELECT * FROM tour_dispatch_orders WHERE order_id = ?", (spec.order_id,)
            ).fetchone()
            if existing is not None:
                self.conn.execute("COMMIT")
                row = dict(existing)
                replay_ranking = json.loads(row.get("ranking_blob") or "{}")
                replay_quota = json.loads(row.get("quota_blob") or "[]")
                ids_rows = self.conn.execute(
                    "SELECT ledger_id FROM tour_dispatch_quota_ledger WHERE order_id = ? ORDER BY ledger_id",
                    (spec.order_id,),
                ).fetchall()
                return BookOutcome(
                    kind="replay",
                    order_id=spec.order_id,
                    replay_row=row,
                    trace_id=row.get("trace_id"),
                    quota_ledger_ids=[int(r["ledger_id"]) for r in ids_rows],
                    quota_usage=replay_quota,
                    attempts=int(row.get("attempts") or 1),
                )

            cur = self.conn.execute(
                """
                SELECT revision_no, config_hash, body_json
                FROM tour_strategy_versions
                WHERE strategy_id = ? AND is_current = 1
                """,
                (spec.strategy_id,),
            ).fetchone()
            if cur is None:
                raise RuntimeError(f"Active strategy missing for {spec.strategy_id}")
            current_bundle = TourStrategyVault.bundle_from_dict(
                json.loads(cur["body_json"]), str(cur["config_hash"])
            )

            # Revision fence: the ranking must have been produced under the strategy
            # that is current at commit time.  A concurrent rollback/bump triggers a
            # re-rank by the engine instead of booking a stale榜单.
            if current_bundle.config_hash != bundle.config_hash:
                self.conn.execute("COMMIT")
                return BookOutcome(
                    kind="fence_mismatch",
                    order_id=spec.order_id,
                    current_bundle=current_bundle,
                )

            deadline = spec.effective_deadline_ts()
            if deadline is not None and int(decision_ts) >= int(deadline):
                trace_id = self._insert_trace_row(ranking, ts_val)
                self._insert_order_row(
                    spec,
                    status="expired_deadline",
                    reason_code="dispatch_deadline_passed",
                    decision_ts=int(decision_ts),
                    ranking=ranking,
                    quota_usage=[],
                    disabled_keys=[],
                    trace_id=trace_id,
                    ts_val=ts_val,
                )
                self.conn.execute("COMMIT")
                return BookOutcome(
                    kind="expired",
                    order_id=spec.order_id,
                    trace_id=trace_id,
                    quota_usage=[],
                )

            live_status = self._load_quota_status_tx()
            policy = QuotaPolicy.resolve(
                current_bundle,
                persisted_status=live_status,
                batch_overrides=batch_quota_overrides,
                # Order-level overrides win over batch-level ones.
                extra_disabled=(),
            )
            if spec.quota_overrides:
                policy = QuotaPolicy.resolve(
                    current_bundle,
                    persisted_status=live_status,
                    batch_overrides={**(batch_quota_overrides or {}), **spec.quota_overrides},
                )
            usage = quota_usage_from_ranking(ranking, spec.explicit_quota_usage)
            disabled_keys = policy.disabled_among(u["quota_key"] for u in usage)

            if disabled_keys:
                # THE invariant: disabled quota lines never enter the quota ledger,
                # regardless of concurrent rollback timing.
                trace_id = self._insert_trace_row(ranking, ts_val)
                self._insert_order_row(
                    spec,
                    status="rejected_quota_disabled",
                    reason_code="disabled_quota_line",
                    decision_ts=int(decision_ts),
                    ranking=ranking,
                    quota_usage=usage,
                    disabled_keys=disabled_keys,
                    trace_id=trace_id,
                    ts_val=ts_val,
                )
                self.conn.execute("COMMIT")
                return BookOutcome(
                    kind="quota_disabled",
                    order_id=spec.order_id,
                    trace_id=trace_id,
                    quota_usage=usage,
                    disabled_keys=disabled_keys,
                )

            trace_id = self._insert_trace_row(ranking, ts_val)
            ranking["trace_id"] = trace_id
            self._insert_order_row(
                spec,
                status="dispatched",
                reason_code="ok",
                decision_ts=int(decision_ts),
                ranking=ranking,
                quota_usage=usage,
                disabled_keys=[],
                trace_id=trace_id,
                ts_val=ts_val,
            )
            quota_ids: list[int] = []
            for item in usage:
                cur_q = self.conn.execute(
                    """
                    INSERT INTO tour_dispatch_quota_ledger (
                        order_id, batch_id, quota_scope, quota_key, units,
                        revision_no, config_hash, entry_status, created_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'booked', ?)
                    """,
                    (
                        spec.order_id,
                        spec.batch_id,
                        item.get("quota_scope", "submarket"),
                        item["quota_key"],
                        int(item["units"]),
                        current_bundle.revision_no,
                        current_bundle.config_hash,
                        ts_val,
                    ),
                )
                quota_ids.append(int(cur_q.lastrowid or 0))
            self.conn.execute("COMMIT")
            return BookOutcome(
                kind="dispatched",
                order_id=spec.order_id,
                trace_id=trace_id,
                quota_ledger_ids=quota_ids,
                quota_usage=usage,
            )
        except sqlite3.IntegrityError:
            # Concurrent duplicate of the same order_id: fall back to the stored row.
            try:
                self.conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            row = self.conn.execute(
                "SELECT * FROM tour_dispatch_orders WHERE order_id = ?", (spec.order_id,)
            ).fetchone()
            if row is None:
                raise
            existing = dict(row)
            ids_rows = self.conn.execute(
                "SELECT ledger_id FROM tour_dispatch_quota_ledger WHERE order_id = ? ORDER BY ledger_id",
                (spec.order_id,),
            ).fetchall()
            return BookOutcome(
                kind="replay",
                order_id=spec.order_id,
                replay_row=existing,
                trace_id=existing.get("trace_id"),
                quota_ledger_ids=[int(r["ledger_id"]) for r in ids_rows],
                quota_usage=json.loads(existing.get("quota_blob") or "[]"),
                attempts=int(existing.get("attempts") or 1),
            )
        except Exception:
            try:
                self.conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise


def digest_ranking(ranking: dict[str, Any]) -> str:
    """Stable payload fingerprint used for audit/debugging (not an idempotency key)."""
    from estate_tour_rank.core.tour_persistence import digest_structure

    canonical = {
        "trace_req_id": ranking.get("trace_req_id"),
        "revision_no": ranking.get("revision_no"),
        "config_hash": ranking.get("config_hash"),
        "ranked_slate": [
            {
                "rank": item.get("rank"),
                "listing_id": item.get("listing_id"),
                "final_tour_score": item.get("final_tour_score"),
                "deal_probability": item.get("deal_probability"),
            }
            for item in ranking.get("ranked_slate", [])
        ],
    }
    return digest_structure(canonical)
