"""Deterministic adversarial verification (``fuzz`` / ``fault-replay``).

Runs a battery of peak-hour fault scenarios against a live orchestrator and returns a
structured report with a ``violations`` list.  The same suite backs the
``python -m estate_tour_rank.cli fuzz`` / ``fault-replay`` probes and the unit tests.

Scenarios
---------
1. ``equivalence``        : shuffled batch with gaps; every order's scores/ranking
                            exactly match standalone ``sort_listings_pool``.
2. ``permutation``        : two differently shuffled batches yield identical per-order
                            canonical slates.
3. ``idempotent_retry``   : replaying the same batch adds no ledger/quota rows and
                            returns the original rankings.
4. ``disabled_quota``     : a disabled quota line is never booked; dependent orders are
                            rejected with explicit reasons; independent orders still send.
5. ``deadline_admission`` : past/boundary deadlines are rejected immediately; future
                            deadlines dispatch; the batch never blocks.
6. ``rollback_race``      : a concurrent bump/rollback loop races a 30-order batch;
                            ledger consistency and the disabled-quota invariant hold.
7. ``post_rollback_gate`` : after settling on a quota-disabling rollback, fresh orders
                            are gated without any disabled-quota ledger rows.
"""

from __future__ import annotations

import copy
import json
import random
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from estate_tour_rank.tour_batch_dispatch.batch_document import generate_batch_document

CANONICAL_SLATE_KEYS = (
    "rank",
    "listing_id",
    "submarket",
    "agent_id",
    "ips_multiplier",
    "deal_probability",
    "ood_flagged",
    "active_price_drop",
    "drop_status",
    "fatigue_penalized",
    "final_tour_score",
    "dominant_constraint",
)


def canonical_slate(ranking: dict[str, Any]) -> list[tuple[Any, ...]]:
    return [tuple(item.get(key) for key in CANONICAL_SLATE_KEYS) for item in ranking.get("ranked_slate", [])]


@dataclass
class FuzzReport:
    seed: int
    scenarios: dict[str, dict[str, Any]] = field(default_factory=dict)
    violations: list[str] = field(default_factory=list)
    elapsed_ms: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": "fuzz_fault_replay",
            "seed": self.seed,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "scenarios": self.scenarios,
            "violations": self.violations,
            "ok": not self.violations,
        }


class FuzzRunner:
    def __init__(self, orch: Any, seed: int = 20261209) -> None:
        self.orch = orch
        self.seed = seed
        self.rng = random.Random(seed)
        self.violations: list[str] = []
        self.scenarios: dict[str, dict[str, Any]] = {}

    def _check(self, scenario: str, condition: bool, detail: str) -> None:
        if not condition:
            self.violations.append(f"[{scenario}] {detail}")

    def _db_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.orch.bridge.db_file))
        conn.row_factory = sqlite3.Row
        return conn

    # -- scenario 1 -----------------------------------------------------------

    def scenario_equivalence(self) -> dict[str, Any]:
        doc = generate_batch_document(
            n_orders=16,
            listings_per_order=12,
            seed=self.seed + 1,
            shuffled=True,
            gap_every=5,
            deadline_offset_s=None,
            order_id_prefix=f"fuzz-equiv-{self.seed}",
        )
        report = self.orch.dispatch_mixed_batch(doc)
        mismatches: list[str] = []
        compared = 0
        for result in report["results"]:
            if result["status"] == "empty_slot":
                continue
            order_doc = next(
                slot for slot in doc["orders"]
                if isinstance(slot, dict) and slot.get("order_id") == result["order_id"]
            )
            solo = self.orch.sort_listings_pool(copy.deepcopy(order_doc))
            compared += 1
            if canonical_slate(result["ranking"]) != canonical_slate(solo):
                mismatches.append(result["order_id"])
        self._check("equivalence", not mismatches, f"slate mismatch for orders: {mismatches[:5]}")
        detail = {"compared_orders": compared, "mismatches": mismatches, "counts": report["counts"]}
        self.scenarios["equivalence"] = detail
        return detail

    # -- scenario 2 -----------------------------------------------------------

    def scenario_permutation(self) -> dict[str, Any]:
        base = generate_batch_document(
            n_orders=12,
            listings_per_order=10,
            seed=self.seed + 2,
            shuffled=False,
            deadline_offset_s=None,
            order_id_prefix="fuzz-perm-a",
        )
        doc_a = copy.deepcopy(base)
        doc_a["batch_id"] = f"perm-a-{self.seed}"
        rep_a = self.orch.dispatch_mixed_batch(doc_a)

        doc_b = copy.deepcopy(base)
        doc_b["batch_id"] = f"perm-b-{self.seed}"
        for order in doc_b["orders"]:
            order["order_id"] = order["order_id"].replace("fuzz-perm-a", "fuzz-perm-b")
            order["trace_req_id"] = order["trace_req_id"].replace("fuzz-perm-a", "fuzz-perm-b")
        self.rng.shuffle(doc_b["orders"])
        rep_b = self.orch.dispatch_mixed_batch(doc_b)

        map_a = {r["order_id"].replace("fuzz-perm-a", "x"): canonical_slate(r["ranking"]) for r in rep_a["results"]}
        map_b = {r["order_id"].replace("fuzz-perm-b", "x"): canonical_slate(r["ranking"]) for r in rep_b["results"]}
        diffs = [key for key in map_a if map_a.get(key) != map_b.get(key)]
        self._check("permutation", not diffs, f"permutation changed slates: {diffs[:5]}")
        detail = {"orders": len(map_a), "order_differences": diffs}
        self.scenarios["permutation"] = detail
        return detail

    # -- scenario 3 -----------------------------------------------------------

    def scenario_idempotent_retry(self) -> dict[str, Any]:
        doc = generate_batch_document(
            n_orders=12,
            listings_per_order=9,
            seed=self.seed + 3,
            shuffled=True,
            deadline_offset_s=7200,
            order_id_prefix=f"fuzz-retry-{self.seed}",
        )
        first = self.orch.dispatch_mixed_batch(doc)
        ledger = self.orch.batch_dispatch.ledger
        orders_before = ledger.count_orders()
        quota_before = ledger.count_quota_entries()
        first_slates = {
            r["order_id"]: canonical_slate(r["ranking"])
            for r in first["results"]
            if r["status"] != "empty_slot"
        }
        first_statuses = {
            r["order_id"]: r["status"]
            for r in first["results"]
            if r["status"] != "empty_slot"
        }

        second = self.orch.dispatch_mixed_batch(copy.deepcopy(doc))
        orders_after = ledger.count_orders()
        quota_after = ledger.count_quota_entries()
        replay_bad: list[str] = []
        for r in second["results"]:
            if r["status"] == "empty_slot":
                continue
            expected_status = (
                "idempotent_replay"
                if first_statuses.get(r["order_id"]) == "dispatched"
                else first_statuses.get(r["order_id"])
            )
            if not r["idempotent_replay"] or r["status"] != expected_status:
                replay_bad.append(
                    f"{r['order_id']}: expected {expected_status}, got {r['status']} "
                    f"(replay={r['idempotent_replay']})"
                )
            if canonical_slate(r["ranking"]) != first_slates.get(r["order_id"]):
                replay_bad.append(f"{r['order_id']}:slate_changed")
        self._check("idempotent_retry", orders_before == orders_after,
                    f"order ledger rows grew {orders_before} -> {orders_after}")
        self._check("idempotent_retry", quota_before == quota_after,
                    f"quota ledger rows grew {quota_before} -> {quota_after}")
        self._check("idempotent_retry", not replay_bad, f"retry problems: {replay_bad[:5]}")
        detail = {
            "orders": len(first_slates),
            "order_rows_before": orders_before,
            "order_rows_after": orders_after,
            "quota_rows_before": quota_before,
            "quota_rows_after": quota_after,
            "replay_problems": replay_bad[:5],
        }
        self.scenarios["idempotent_retry"] = detail
        return detail

    # -- scenario 4 -----------------------------------------------------------

    def scenario_disabled_quota(self) -> dict[str, Any]:
        key = "riverside_new"
        ledger = self.orch.batch_dispatch.ledger
        ledger.enable_quota(key, reason="fuzz_reset")
        ledger.disable_quota(key, reason=f"fuzz_disable_{self.seed}")
        doc = generate_batch_document(
            n_orders=10,
            listings_per_order=12,
            seed=self.seed + 4,
            shuffled=True,
            deadline_offset_s=3600,
            order_id_prefix=f"fuzz-dq-{self.seed}",
        )
        batch_id = doc["batch_id"]
        rep = self.orch.dispatch_mixed_batch(doc)

        conn = self._db_conn()
        try:
            booked_disabled = conn.execute(
                """
                SELECT q.order_id FROM tour_dispatch_quota_ledger q
                JOIN tour_dispatch_orders o ON o.order_id = q.order_id
                WHERE o.batch_id = ? AND q.quota_key = ?
                """,
                (batch_id, key),
            ).fetchall()
        finally:
            conn.close()
        booked_disabled_ids = [r["order_id"] for r in booked_disabled]

        gate_bad: list[str] = []
        rejected = 0
        dispatched_with_disabled = []
        for r in rep["results"]:
            if r["status"] == "empty_slot":
                continue
            used_keys = {u["quota_key"] for u in r["quota_usage"]}
            if r["status"] == "rejected_quota_disabled":
                rejected += 1
                if key not in r["disabled_quota_keys"]:
                    gate_bad.append(f"{r['order_id']}:missing_disabled_mark")
                if r["quota_ledger_ids"]:
                    gate_bad.append(f"{r['order_id']}:quota_ids_on_reject")
            elif r["status"] == "dispatched":
                if key in used_keys:
                    dispatched_with_disabled.append(r["order_id"])
        self._check("disabled_quota", not booked_disabled_ids,
                    f"disabled key {key} booked for orders {booked_disabled_ids[:5]}")
        self._check("disabled_quota", not dispatched_with_disabled,
                    f"dispatched orders still consume disabled quota: {dispatched_with_disabled[:5]}")
        self._check("disabled_quota", rejected > 0, "expected at least one quota-rejected order")
        self._check("disabled_quota", not gate_bad, f"gate problems: {gate_bad[:5]}")
        ledger.enable_quota(key, reason="fuzz_restore")
        detail = {
            "disabled_key": key,
            "rejected": rejected,
            "dispatched": rep["counts"].get("dispatched", 0),
            "disabled_booked_rows": booked_disabled_ids,
            "gate_problems": gate_bad[:5],
        }
        self.scenarios["disabled_quota"] = detail
        return detail

    # -- scenario 5 -----------------------------------------------------------

    def scenario_deadline(self) -> dict[str, Any]:
        now = 1_733_400_000
        orders = []
        specs = [
            ("DL-past", now - 1, "expired_deadline"),
            ("DL-boundary", now, "expired_deadline"),
            ("DL-future", now + 900, "dispatched"),
        ]
        for oid, deadline, expected in specs:
            orders.append({
                "order_id": f"fuzz-dl-{self.seed}-{oid}",
                "store_id": "store_deadline",
                "trace_req_id": f"fuzz-dl-trace-{oid}",
                "now_ts": now,
                "slate_size": 8,
                "booked_listing_ids": [],
                "deadline_ts": deadline,
                "listings": _sample_listings(),
            })
        doc = {"batch_id": f"fuzz-dl-batch-{self.seed}", "now_ts": now, "dispatch_now_ts": now, "orders": orders}
        rep = self.orch.dispatch_mixed_batch(doc, decision_ts=now)
        problems: list[str] = []
        by_id = {r["order_id"]: r for r in rep["results"]}
        for oid, _deadline, expected in specs:
            key = f"fuzz-dl-{self.seed}-{oid}"
            r = by_id.get(key)
            if r is None or r["status"] != expected:
                problems.append(f"{oid}: expected {expected}, got {r['status'] if r else None}")
            if expected == "expired_deadline" and r and r["quota_ledger_ids"]:
                problems.append(f"{oid}: expired order wrote quota rows")
        self._check("deadline", not problems, f"deadline admission problems: {problems}")
        detail = {"decision_ts": now, "results": {k: v["status"] for k, v in by_id.items()}, "problems": problems}
        self.scenarios["deadline_admission"] = detail
        return detail

    # -- scenario 6 -----------------------------------------------------------

    def scenario_rollback_race(self) -> dict[str, Any]:
        reg = self.orch.strategy_registry
        sid = "urban_buyer_primary"
        # Establish a disable revision and a re-enable revision on top of the bootstrap rev1.
        current = reg.current_strategy(sid).revision_no
        reg.bump_strategy(sid, {
            "district_quota": {"slate_size": 8, "submarket_shares": {"core_school": 0.5, "metro_commute": 0.5},
                                "disabled_submarkets": ["riverside_new"]},
        }, expected_revision=current, change_tag=f"fuzz-disable-{self.seed}")
        rev_disabled = reg.current_strategy(sid).revision_no
        reg.bump_strategy(sid, {
            "district_quota": {"slate_size": 8,
                               "submarket_shares": {"core_school": 0.4, "metro_commute": 0.35, "riverside_new": 0.25}},
        }, expected_revision=rev_disabled, change_tag=f"fuzz-enable-{self.seed}")
        rev_enabled = reg.current_strategy(sid).revision_no

        stop = threading.Event()
        racer_errors: list[str] = []

        def racer() -> None:
            while not stop.is_set():
                try:
                    cur = reg.current_strategy(sid).revision_no
                    if cur == rev_enabled:
                        reg.rollback_strategy(sid, target_revision=rev_disabled,
                                               expected_current_revision=rev_enabled)
                    elif cur == rev_disabled:
                        reg.bump_strategy(sid, {
                            "district_quota": {"slate_size": 8,
                                               "submarket_shares": {"core_school": 0.4, "metro_commute": 0.35,
                                                                    "riverside_new": 0.25}},
                        }, expected_revision=rev_disabled, change_tag=f"fuzz-race-enable-{time.time_ns()}")
                    else:
                        # Some other revision won the race; roll back to the disabled one if possible.
                        reg.rollback_strategy(sid, target_revision=rev_disabled, expected_current_revision=cur)
                except Exception as exc:  # optimistic collisions are expected under contention
                    racer_errors.append(f"{type(exc).__name__}: {exc}")
                time.sleep(0.001 + self.rng.random() * 0.003)

        thread = threading.Thread(target=racer, name="fuzz-rollback-racer", daemon=True)
        thread.start()
        race_error: str | None = None
        rep: dict[str, Any] | None = None
        try:
            doc = generate_batch_document(
                n_orders=30,
                listings_per_order=12,
                seed=self.seed + 5,
                shuffled=True,
                gap_every=10,
                deadline_offset_s=3600,
                order_id_prefix=f"fuzz-race-{self.seed}",
            )
            rep = self.orch.dispatch_mixed_batch(doc)
        except Exception as exc:  # noqa: BLE001
            race_error = f"{type(exc).__name__}: {exc}"
        finally:
            stop.set()
            thread.join(timeout=10)

        problems: list[str] = []
        if race_error:
            problems.append(f"batch raised: {race_error}")
        if thread.is_alive():
            problems.append("racer thread did not stop")
        if rep is not None:
            valid_statuses = {"dispatched", "idempotent_replay", "expired_deadline",
                              "rejected_quota_disabled", "held_strategy_changing", "invalid_order", "empty_slot"}
            bad_status = [r["order_id"] for r in rep["results"] if r["status"] not in valid_statuses]
            if bad_status:
                problems.append(f"invalid statuses: {bad_status[:5]}")
            held = [r["order_id"] for r in rep["results"] if r["status"] == "held_strategy_changing"]
            if len(held) > 3:
                problems.append(f"too many fence-exhausted holds: {held[:5]}")

            conn = self._db_conn()
            try:
                # Referential integrity of the quota ledger.
                orphan = conn.execute(
                    "SELECT COUNT(*) AS c FROM tour_dispatch_quota_ledger q "
                    "LEFT JOIN tour_dispatch_orders o ON q.order_id = o.order_id WHERE o.order_id IS NULL"
                ).fetchone()["c"]
                if orphan:
                    problems.append(f"{orphan} orphan quota ledger rows")
                # Disabled quota must never appear on a rejected order's ledger rows.
                forbidden = conn.execute(
                    """
                    SELECT COUNT(*) AS c FROM tour_dispatch_quota_ledger q
                    JOIN tour_dispatch_orders o ON q.order_id = o.order_id
                    WHERE o.status = 'rejected_quota_disabled'
                    """
                ).fetchone()["c"]
                if forbidden:
                    problems.append(f"{forbidden} quota rows attached to rejected orders")
                # Every dispatched hash is a known strategy revision hash.
                unknown = conn.execute(
                    """
                    SELECT COUNT(*) AS c FROM tour_dispatch_orders o
                    WHERE o.status = 'dispatched'
                      AND o.config_hash NOT IN (SELECT config_hash FROM tour_strategy_versions)
                    """
                ).fetchone()["c"]
                if unknown:
                    problems.append(f"{unknown} dispatched rows with unknown config_hash")
            finally:
                conn.close()

        self._check("rollback_race", not problems, "; ".join(problems))
        detail = {
            "race_error": race_error,
            "racer_errors_sample": racer_errors[:3],
            "racer_error_count": len(racer_errors),
            "counts": rep["counts"] if rep else {},
            "problems": problems,
        }
        self.scenarios["rollback_race"] = detail
        return detail

    # -- scenario 7 -----------------------------------------------------------

    def scenario_post_rollback_gate(self) -> dict[str, Any]:
        reg = self.orch.strategy_registry
        sid = "urban_buyer_primary"
        # Build a fresh quota-disabling revision on top of the highest revision number
        # (the vault's optimistic lock tracks the latest revision, while rollback flips
        # the is_current flag), then an enabling revision and roll back to the disabled
        # one so the batch races against a genuine rollback-to-disabled state.
        latest_rev = max(r.revision_no for r in reg.list_revisions(sid))
        disabled_bundle = reg.bump_strategy(sid, {
            "district_quota": {"slate_size": 8, "submarket_shares": {"core_school": 0.5, "metro_commute": 0.5},
                               "disabled_submarkets": ["riverside_new"]},
        }, expected_revision=latest_rev, change_tag=f"fuzz-post-disable-{self.seed}")
        target_rev = disabled_bundle.revision_no
        enabled_bundle = reg.bump_strategy(sid, {
            "district_quota": {"slate_size": 8,
                               "submarket_shares": {"core_school": 0.4, "metro_commute": 0.35, "riverside_new": 0.25}},
        }, expected_revision=target_rev, change_tag=f"fuzz-post-enable-{self.seed}")
        reg.rollback_strategy(sid, target_revision=target_rev,
                              expected_current_revision=enabled_bundle.revision_no)

        doc = generate_batch_document(
            n_orders=6,
            listings_per_order=12,
            seed=self.seed + 6,
            shuffled=False,
            deadline_offset_s=3600,
            order_id_prefix=f"fuzz-postgate-{self.seed}",
        )
        batch_id = doc["batch_id"]
        rep = self.orch.dispatch_mixed_batch(doc)
        conn = self._db_conn()
        try:
            booked = conn.execute(
                """
                SELECT COUNT(*) AS c FROM tour_dispatch_quota_ledger q
                JOIN tour_dispatch_orders o ON o.order_id = q.order_id
                WHERE o.batch_id = ? AND q.quota_key = 'riverside_new'
                """,
                (batch_id,),
            ).fetchone()["c"]
        finally:
            conn.close()
        statuses = {r["order_id"]: r["status"] for r in rep["results"] if r["status"] != "empty_slot"}
        all_rejected = all(s == "rejected_quota_disabled" for s in statuses.values())
        self._check("post_rollback_gate", booked == 0, f"disabled quota booked after rollback: {booked} rows")
        self._check("post_rollback_gate", all_rejected, f"expected all rejected, got {statuses}")
        detail = {"target_revision": target_rev, "booked_disabled_rows": booked, "statuses": statuses}
        self.scenarios["post_rollback_gate"] = detail
        return detail

    # -- runner ---------------------------------------------------------------

    def run(self, scenarios: tuple[str, ...] | None = None) -> FuzzReport:
        started = time.perf_counter()
        runners: dict[str, Callable[[], dict[str, Any]]] = {
            "equivalence": self.scenario_equivalence,
            "permutation": self.scenario_permutation,
            "idempotent_retry": self.scenario_idempotent_retry,
            "disabled_quota": self.scenario_disabled_quota,
            "deadline_admission": self.scenario_deadline,
            "rollback_race": self.scenario_rollback_race,
            "post_rollback_gate": self.scenario_post_rollback_gate,
        }
        selected = scenarios or tuple(runners)
        for name in selected:
            try:
                runners[name]()
            except Exception as exc:  # noqa: BLE001
                self.violations.append(f"[{name}] scenario raised {type(exc).__name__}: {exc}")
                self.scenarios[name] = {"raised": f"{type(exc).__name__}: {exc}"}
        return FuzzReport(
            seed=self.seed,
            scenarios=self.scenarios,
            violations=self.violations,
            elapsed_ms=(time.perf_counter() - started) * 1000.0,
        )


def _sample_listings() -> list[dict[str, Any]]:
    """Small fixed pool spanning all three submarkets for deadline scenario orders."""
    return [
        {
            "listing_id": f"dl_apt_{i:02d}",
            "compound_id": f"cmp_dl_{i % 3}",
            "submarket": ("core_school", "metro_commute", "riverside_new")[i % 3],
            "agent_id": f"ag_dl_{i % 4}",
            "floor_band": ("low", "mid", "high")[i % 3],
            "verified": True,
            "drop_ts": 0,
            "drop_expiry_ts": 0,
            "price_drop_pct": 0.0,
            "click_pos": (i % 9) + 1,
            "historical_tour_ctr": 0.22 + 0.01 * i,
            "school_district_score": 0.8 + 0.01 * (i % 10),
            "price_per_sqm_edge": 0.8,
            "layout_fit": 0.85,
            "transit_access": 0.85,
            "commute_km": 4.0,
        }
        for i in range(9)
    ]


def run_fuzz(orch: Any, seed: int = 20261209, scenarios: tuple[str, ...] | None = None) -> FuzzReport:
    return FuzzRunner(orch, seed=seed).run(scenarios=scenarios)
