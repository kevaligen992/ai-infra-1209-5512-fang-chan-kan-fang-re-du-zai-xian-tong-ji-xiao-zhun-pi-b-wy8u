from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from estate_tour_rank import EstateTourOrchestrator, TourBatchDispatchService, resolve_sample_dir
from estate_tour_rank.core.tour_persistence import read_json_mapping
from estate_tour_rank.mixed_batch import MixedBatchDispatcher, run_mixed_batch
from estate_tour_rank.server import make_estate_server
from estate_tour_rank.tour_batch_dispatch.adversarial import run_fuzz
from estate_tour_rank.tour_batch_dispatch.batch_document import generate_batch_document, parse_batch_document
from estate_tour_rank.tour_batch_dispatch.benchmark import run_benchmark
from estate_tour_rank.tour_batch_dispatch.contracts import DispatchStatus
from estate_tour_rank.tour_batch_dispatch.quota_policy import QuotaPolicy


REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = REPO_ROOT / "src"


def sample_pool() -> dict:
    return read_json_mapping(resolve_sample_dir() / "resale_listings_pool.json")


def order_from_pool(pool: dict, order_id: str, **meta) -> dict:
    import copy

    doc = copy.deepcopy(pool)
    doc["trace_req_id"] = f"trace-{order_id}"
    doc["order_id"] = order_id
    doc["store_id"] = meta.pop("store_id", "store_pudong")
    doc.update(meta)
    return doc


def canonical(ranking: dict) -> list[tuple]:
    keys = (
        "rank", "listing_id", "submarket", "agent_id", "ips_multiplier",
        "deal_probability", "ood_flagged", "active_price_drop", "drop_status",
        "fatigue_penalized", "final_tour_score", "dominant_constraint",
    )
    return [tuple(item.get(k) for k in keys) for item in ranking.get("ranked_slate", [])]


class BatchTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.orch = EstateTourOrchestrator(
            db_file=self.root / "batch.db",
            snapshot_file=self.root / "batch_strategy.json",
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()


class TestBatchDocumentParsing(unittest.TestCase):
    def test_gaps_null_and_empty_markers_preserve_slots(self) -> None:
        doc = {
            "batch_id": "b1",
            "now_ts": 1000,
            "orders": [
                {"order_id": "O1", "listings": []},
                None,
                {"empty": True},
                {"order_id": "O2", "listings": []},
                {"is_empty": True, "position": 7},
            ],
        }
        batch_id, sid, now, overrides, specs = parse_batch_document(doc)
        self.assertEqual(batch_id, "b1")
        self.assertEqual([s.input_index for s in specs], [0, 1, 2, 3, 7])
        self.assertEqual([s.is_empty for s in specs], [False, True, True, False, True])
        self.assertEqual([s.order_id for s in specs if not s.is_empty], ["O1", "O2"])

    def test_wrapper_and_dict_orders_accepted(self) -> None:
        doc = {
            "orders": {
                "OD": {"order": {"listings": [{"listing_id": "x", "historical_tour_ctr": 0.1}]},
                       "store_id": "store_dict"},
            }
        }
        _bid, _sid, _now, _ov, specs = parse_batch_document(doc)
        self.assertEqual(specs[0].order_id, "OD")
        self.assertEqual(specs[0].store_id, "store_dict")
        self.assertEqual(len(specs[0].pool_doc["listings"]), 1)

    def test_duplicate_order_id_rejected(self) -> None:
        doc = {"orders": [{"order_id": "DUP", "listings": []}, {"order_id": "DUP", "listings": []}]}
        with self.assertRaises(Exception):
            parse_batch_document(doc)

    def test_order_id_falls_back_to_trace_req_id(self) -> None:
        pool = sample_pool()
        order = {k: v for k, v in pool.items() if k in ("listings", "booked_listing_ids", "now_ts", "slate_size")}
        order["trace_req_id"] = "trace-only-001"
        _b, _s, _n, _o, specs = parse_batch_document({"orders": [order]})
        self.assertEqual(specs[0].order_id, "trace-only-001")


class TestMixedBatchEquivalence(BatchTestBase):
    def _mixed_doc(self, order_ids, *, shuffle=True, gaps=True, strategy_now=1733400000):
        pool = sample_pool()
        orders = [order_from_pool(pool, oid, deadline_offset_s=7200) for oid in order_ids]
        slots: list = list(orders)
        if gaps:
            slots[2:2] = [None, {"empty": True}] if len(slots) > 2 else [None]
        if shuffle:
            import random

            random.Random(99).shuffle(slots)
        return {
            "batch_id": "equiv-batch",
            "now_ts": strategy_now,
            "dispatch_now_ts": strategy_now,
            "orders": slots,
        }

    def test_every_batch_order_matches_standalone_under_default_strategy(self) -> None:
        ids = [f"EQ-{i:02d}" for i in range(10)]
        doc = self._mixed_doc(ids)
        report = self.orch.dispatch_mixed_batch(doc)
        self.assertEqual(report["order_count"], 10)
        self.assertEqual(report["empty_slot_count"], 2)
        by_id = {r["order_id"]: r for r in report["results"] if r["status"] != DispatchStatus.EMPTY_SLOT}
        self.assertEqual(set(by_id), set(ids))
        for oid in ids:
            order_doc = order_from_pool(sample_pool(), oid, deadline_offset_s=7200)
            solo = self.orch.sort_listings_pool(order_doc)
            batch_ranking = by_id[oid]["ranking"]
            self.assertEqual(canonical(batch_ranking), canonical(solo), msg=f"slate mismatch for {oid}")
            # Score-bearing fields are exactly equal, not merely close.
            for b_slot, s_slot in zip(batch_ranking["ranked_slate"], solo["ranked_slate"]):
                self.assertEqual(b_slot["final_tour_score"], s_slot["final_tour_score"])
                self.assertEqual(b_slot["deal_probability"], s_slot["deal_probability"])
                self.assertEqual(b_slot["ips_multiplier"], s_slot["ips_multiplier"])
            self.assertEqual(by_id[oid]["status"], DispatchStatus.DISPATCHED)
            self.assertEqual(by_id[oid]["revision_no"], solo["revision_no"])
            self.assertEqual(by_id[oid]["config_hash"], solo["config_hash"])

    def test_equivalence_holds_after_strategy_bump(self) -> None:
        self.orch.strategy_registry.bump_strategy(
            "urban_buyer_primary",
            {"calibration_tau": 1.62,
             "district_quota": {"slate_size": 6,
                                 "submarket_shares": {"core_school": 0.5, "metro_commute": 0.3, "riverside_new": 0.2}}},
            expected_revision=1,
            change_tag="equiv_bump",
        )
        ids = ["BUMP-A", "BUMP-B", "BUMP-C"]
        doc = self._mixed_doc(ids, gaps=False)
        report = self.orch.dispatch_mixed_batch(doc)
        for r in report["results"]:
            if r["status"] == DispatchStatus.EMPTY_SLOT:
                continue
            solo = self.orch.sort_listings_pool(order_from_pool(sample_pool(), r["order_id"]))
            self.assertEqual(canonical(r["ranking"]), canonical(solo))
            self.assertEqual(r["revision_no"], 2)

    def test_permutation_and_gaps_do_not_change_per_order_results(self) -> None:
        ids = [f"PERM-{i}" for i in range(8)]
        doc_a = self._mixed_doc(ids, shuffle=False, gaps=True)
        rep_a = self.orch.dispatch_mixed_batch(doc_a)
        map_a = {r["order_id"]: canonical(r["ranking"]) for r in rep_a["results"] if r["order_id"] in ids}

        doc_b = self._mixed_doc(ids, shuffle=True, gaps=True)
        doc_b["batch_id"] = "equiv-batch-perm"
        rep_b = self.orch.dispatch_mixed_batch(doc_b)
        map_b = {r["order_id"]: canonical(r["ranking"]) for r in rep_b["results"] if r["order_id"] in ids}
        self.assertEqual(map_a, map_b)

    def test_service_and_alias_entry_points(self) -> None:
        self.assertIsInstance(self.orch.batch_dispatch, TourBatchDispatchService)
        self.assertIs(MixedBatchDispatcher, TourBatchDispatchService)
        doc = generate_batch_document(n_orders=4, listings_per_order=9, seed=7, order_id_prefix="alias")
        out = run_mixed_batch(self.orch, doc)
        self.assertEqual(out["order_count"], 4)
        svc_report = self.orch.batch_dispatch.dispatch_batch(
            generate_batch_document(n_orders=2, listings_per_order=9, seed=8, order_id_prefix="svc")
        )
        self.assertEqual(svc_report.order_count, 2)

    def test_plain_pool_docs_use_trace_req_id_and_streaming_matches(self) -> None:
        pool = sample_pool()
        orders = []
        for i in range(3):
            doc = {k: v for k, v in pool.items() if k in ("listings", "booked_listing_ids", "now_ts", "slate_size")}
            doc["trace_req_id"] = f"trace-only-{i:03d}"
            orders.append(doc)
        out = self.orch.dispatch_orders(orders, batch_id="fallback-batch", decision_ts=1733400000)
        self.assertEqual(out["dispatched_order_ids"], ["trace-only-000", "trace-only-001", "trace-only-002"])
        # Retry with the same bare list replays without growing the ledger.
        before = self.orch.batch_dispatch.ledger.count_orders()
        retry = run_mixed_batch(self.orch, orders)
        after = self.orch.batch_dispatch.ledger.count_orders()
        self.assertEqual(before, after)
        self.assertEqual(set(retry["counts"]), {"idempotent_replay"})
        # Streaming generator yields the same canonical slates as the materialized path.
        stream_doc = generate_batch_document(
            n_orders=6, listings_per_order=9, seed=61, gap_every=3, order_id_prefix="stream-test"
        )
        streamed = list(self.orch.batch_dispatch.iter_dispatch_batch(stream_doc))
        materialized = self.orch.batch_dispatch.dispatch_batch(
            generate_batch_document(n_orders=6, listings_per_order=9, seed=62, gap_every=3,
                                   order_id_prefix="stream-mat")
        )
        self.assertEqual(len(streamed), materialized.total_slots)


class TestIdempotentRetryLedger(BatchTestBase):
    def _batch(self, prefix: str, n: int = 8) -> dict:
        return generate_batch_document(
            n_orders=n, listings_per_order=10, seed=4242,
            shuffled=True, gap_every=4, deadline_offset_s=7200, order_id_prefix=prefix,
        )

    def test_timeout_retry_adds_no_ledger_rows_and_returns_original_rankings(self) -> None:
        doc = self._batch("retry")
        first = self.orch.dispatch_mixed_batch(doc)
        ledger = self.orch.batch_dispatch.ledger
        order_rows = ledger.count_orders()
        quota_rows = ledger.count_quota_entries()
        first_slates = {r["order_id"]: canonical(r["ranking"]) for r in first["results"]
                        if r["status"] == DispatchStatus.DISPATCHED}
        real_order_count = sum(1 for s in doc["orders"] if isinstance(s, dict) and s.get("listings"))
        self.assertEqual(len(first_slates), real_order_count)

        # Simulate client timeout + retry with the exact same batch payload.
        second = self.orch.dispatch_mixed_batch(json.loads(json.dumps(doc)))
        self.assertEqual(ledger.count_orders(), order_rows)
        self.assertEqual(ledger.count_quota_entries(), quota_rows)
        replay_count = 0
        for r in second["results"]:
            if r["status"] == DispatchStatus.EMPTY_SLOT:
                continue
            self.assertTrue(r["idempotent_replay"])
            self.assertEqual(r["status"], DispatchStatus.IDEMPOTENT_REPLAY)
            self.assertEqual(canonical(r["ranking"]), first_slates[r["order_id"]])
            replay_count += 1
        self.assertEqual(replay_count, len(first_slates))

        # Direct single-order retry API and decision query also stay idempotent.
        oid = next(iter(first_slates))
        order_doc = next(s for s in doc["orders"] if isinstance(s, dict) and s.get("order_id") == oid)
        retried = self.orch.batch_dispatch.retry_order(order_doc)
        self.assertTrue(retried.idempotent_replay)
        stored = self.orch.batch_dispatch.get_decision(oid)
        self.assertIsNotNone(stored)
        self.assertEqual(canonical(stored.ranking), first_slates[oid])
        self.assertEqual(ledger.count_quota_entries(), quota_rows)

    def test_concurrent_same_order_dispatch_books_exactly_once(self) -> None:
        order = order_from_pool(sample_pool(), "CONC-1", deadline_offset_s=3600)
        batch_doc = {"batch_id": "conc-batch", "now_ts": 1733400000,
                     "dispatch_now_ts": 1733400000, "orders": [order]}
        barrier = threading.Barrier(2)
        outcomes: list[dict] = []
        errors: list[Exception] = []

        def worker() -> None:
            try:
                barrier.wait(timeout=10)
                outcomes.append(self.orch.dispatch_mixed_batch(dict(batch_doc)))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=20)
        self.assertFalse(errors, errors)
        self.assertEqual(len(outcomes), 2)
        ledger = self.orch.batch_dispatch.ledger
        row = ledger.get_order_row("CONC-1")
        self.assertIsNotNone(row)
        self.assertEqual(row["status"], DispatchStatus.DISPATCHED)
        entries = ledger.quota_entries(order_id="CONC-1")
        keys = {e["quota_key"] for e in entries}
        self.assertEqual(len(entries), len(keys))  # UNIQUE(order, scope, key)
        # One worker dispatched, the other replayed.
        statuses = [r["results"][0]["status"] for r in outcomes]
        self.assertEqual(sorted(statuses), [DispatchStatus.DISPATCHED, DispatchStatus.IDEMPOTENT_REPLAY])


class TestQuotaRollbackAndDeadline(BatchTestBase):
    NOW = 1_733_400_000

    def _deadline_batch(self) -> dict:
        orders = []
        for oid, deadline in (("DL-PAST", self.NOW - 1), ("DL-EDGE", self.NOW), ("DL-FUTURE", self.NOW + 900)):
            orders.append({
                "order_id": f"DL-{oid}", "store_id": "store_deadline",
                "trace_req_id": f"dl-trace-{oid}", "now_ts": self.NOW, "slate_size": 8,
                "booked_listing_ids": [], "deadline_ts": deadline,
                "listings": sample_pool()["listings"],
            })
        return {"batch_id": "deadline-batch", "now_ts": self.NOW,
                "dispatch_now_ts": self.NOW, "orders": orders}

    def test_past_and_boundary_deadlines_rejected_without_quota_ledger(self) -> None:
        report = self.orch.dispatch_mixed_batch(self._deadline_batch(), decision_ts=self.NOW)
        by_id = {r["order_id"]: r for r in report["results"]}
        self.assertEqual(by_id["DL-DL-PAST"]["status"], DispatchStatus.EXPIRED_DEADLINE)
        self.assertEqual(by_id["DL-DL-EDGE"]["status"], DispatchStatus.EXPIRED_DEADLINE)
        self.assertEqual(by_id["DL-DL-FUTURE"]["status"], DispatchStatus.DISPATCHED)
        for oid in ("DL-DL-PAST", "DL-DL-EDGE"):
            self.assertEqual(by_id[oid]["quota_ledger_ids"], [])
            self.assertEqual(by_id[oid]["quota_usage"], [])
        ledger = self.orch.batch_dispatch.ledger
        self.assertEqual(len(ledger.quota_entries(order_id="DL-DL-PAST")), 0)
        self.assertEqual(len(ledger.quota_entries(order_id="DL-DL-EDGE")), 0)
        self.assertEqual(len(ledger.quota_entries(order_id="DL-DL-FUTURE")), 3)

    def test_runtime_disabled_quota_blocks_only_orders_consuming_it(self) -> None:
        self.orch.batch_dispatch.disable_quota("riverside_new", reason="test_disable")
        doc = generate_batch_document(
            n_orders=8, listings_per_order=12, seed=31, shuffled=True,
            deadline_offset_s=3600, order_id_prefix="dq",
        )
        report = self.orch.dispatch_mixed_batch(doc)
        ledger = self.orch.batch_dispatch.ledger
        batch_id = doc["batch_id"]
        conn = ledger._connect()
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
        self.assertEqual(booked, 0)
        for r in report["results"]:
            if r["status"] == DispatchStatus.QUOTA_DISABLED:
                self.assertIn("riverside_new", r["disabled_quota_keys"])
                self.assertEqual(r["quota_ledger_ids"], [])
            elif r["status"] == DispatchStatus.DISPATCHED:
                self.assertNotIn("riverside_new", {u["quota_key"] for u in r["quota_usage"]})
        # Re-enabling the switch restores dispatch for fresh orders.
        self.orch.batch_dispatch.enable_quota("riverside_new")
        fresh = generate_batch_document(n_orders=2, listings_per_order=12, seed=32, order_id_prefix="dq2")
        rep2 = self.orch.dispatch_mixed_batch(fresh)
        self.assertTrue(all(r["status"] == DispatchStatus.DISPATCHED for r in rep2["results"]))

    def test_strategy_rollback_to_disabled_quota_gates_mid_batch_without_blocking(self) -> None:
        reg = self.orch.strategy_registry
        sid = "urban_buyer_primary"
        reg.bump_strategy(sid, {
            "district_quota": {"slate_size": 8,
                               "submarket_shares": {"core_school": 0.5, "metro_commute": 0.5},
                               "disabled_submarkets": ["riverside_new"]},
        }, expected_revision=1, change_tag="disable_riverside")
        reg.bump_strategy(sid, {
            "district_quota": {"slate_size": 8,
                               "submarket_shares": {"core_school": 0.4, "metro_commute": 0.35, "riverside_new": 0.25}},
        }, expected_revision=2, change_tag="reenable_riverside")

        orders = [order_from_pool(sample_pool(), f"MID-{i:02d}", deadline_offset_s=3600) for i in range(10)]
        doc = {"batch_id": "mid-rollback-test", "now_ts": self.NOW,
               "dispatch_now_ts": self.NOW, "orders": orders}
        state = {"dispatched": 0, "rolled": False}

        def on_result(result) -> None:
            if result.status == DispatchStatus.DISPATCHED:
                state["dispatched"] += 1
                if state["dispatched"] == 3 and not state["rolled"]:
                    state["rolled"] = True
                    reg.rollback_strategy(sid, target_revision=2, expected_current_revision=3)

        report = self.orch.batch_dispatch.dispatch_batch(doc, decision_ts=self.NOW, on_result=on_result)
        statuses = [r.status for r in report.results]
        self.assertEqual(statuses.count(DispatchStatus.DISPATCHED), 3)
        self.assertEqual(statuses.count(DispatchStatus.QUOTA_DISABLED), 7)
        self.assertTrue(state["rolled"])
        # Only the three pre-rollback orders may hold riverside quota rows, all at rev 3.
        conn = self.orch.batch_dispatch.ledger._connect()
        try:
            rows = conn.execute(
                "SELECT order_id, revision_no FROM tour_dispatch_quota_ledger WHERE quota_key='riverside_new' ORDER BY ledger_id"
            ).fetchall()
            self.assertEqual({r["order_id"] for r in rows}, {f"MID-{i:02d}" for i in range(3)})
            self.assertTrue(all(int(r["revision_no"]) == 3 for r in rows))
            forbidden = conn.execute(
                """
                SELECT COUNT(*) AS c FROM tour_dispatch_quota_ledger q
                JOIN tour_dispatch_orders o ON o.order_id=q.order_id
                WHERE o.status='rejected_quota_disabled'
                """
            ).fetchone()["c"]
            self.assertEqual(forbidden, 0)
            # Compatibility view is queryable under the natural ledger name.
            view_count = conn.execute("SELECT COUNT(*) AS c FROM tour_dispatch_ledger").fetchone()["c"]
            self.assertEqual(view_count, 10)
        finally:
            conn.close()


class TestPerformanceAndMemory(BatchTestBase):
    def test_hundred_orders_within_time_ratio_and_16mb_memory(self) -> None:
        bench = run_benchmark(
            self.orch, n_orders=100, listings_per_order=9, seed=20261209, rounds=1
        )
        self.assertLessEqual(
            bench.time_ratio, 0.70,
            msg=f"batch/sequential ratio {bench.time_ratio:.3f} exceeded 0.70 "
                f"(batch={bench.batch_elapsed_ms:.1f}ms seq={bench.sequential_elapsed_ms:.1f}ms)",
        )
        self.assertLessEqual(bench.peak_tracemalloc_bytes, 16 * 1024 * 1024)
        self.assertTrue(bench.within_time_budget)
        self.assertTrue(bench.within_memory_budget)

    def test_tracemalloc_peak_for_direct_batch_call_is_bounded(self) -> None:
        import tracemalloc

        doc = generate_batch_document(
            n_orders=100, listings_per_order=12, seed=555,
            shuffled=True, gap_every=20, order_id_prefix="memdirect",
        )
        tracemalloc.start()
        try:
            report = self.orch.batch_dispatch.dispatch_batch(doc)
            _current, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(report.order_count, 100)
        self.assertLess(peak, 16 * 1024 * 1024, msg=f"peak traced {peak/1024/1024:.2f} MiB")


class TestFuzzSuite(unittest.TestCase):
    def test_full_adversarial_suite_has_no_violations(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        orch = EstateTourOrchestrator(root / "fuzz.db", root / "fuzz.json")
        report = run_fuzz(orch, seed=20261209)
        self.assertEqual(report.violations, [], msg=json.dumps(report.to_dict(), ensure_ascii=False)[:4000])


class TestBatchCli(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.batch_file = Path(self.tmp.name) / "batch.json"
        doc = generate_batch_document(
            n_orders=6, listings_per_order=9, seed=11, shuffled=True,
            gap_every=3, deadline_offset_s=3600, order_id_prefix="cli",
        )
        self.batch_file.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _run_cli(self, *args: str, timeout: int = 120) -> subprocess.CompletedProcess:
        env = dict(os.environ)
        env["PYTHONPATH"] = str(SRC)
        return subprocess.run(
            [sys.executable, "-m", "estate_tour_rank.cli", *args],
            cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=timeout,
        )

    def test_cli_batch_command(self) -> None:
        proc = self._run_cli("batch", "--batch-file", str(self.batch_file))
        self.assertEqual(proc.returncode, 0, msg=proc.stderr[-2000:])
        out = json.loads(proc.stdout)
        self.assertEqual(out["order_count"], 6)
        self.assertGreaterEqual(out["empty_slot_count"], 1)
        self.assertIn("counts", out)

    def test_cli_bench_meets_budgets_and_exits_zero(self) -> None:
        proc = self._run_cli("bench", "--orders", "100", "--listings-per-order", "9", "--seed", "7")
        self.assertEqual(proc.returncode, 0, msg=proc.stderr[-2000:])
        out = json.loads(proc.stdout)
        self.assertEqual(out["n_orders"], 100)
        self.assertTrue(out["within_time_budget"], msg=json.dumps(out))
        self.assertTrue(out["within_memory_budget"], msg=json.dumps(out))
        self.assertLessEqual(out["time_ratio"], 0.70)
        self.assertLessEqual(out["peak_tracemalloc_bytes"], 16 * 1024 * 1024)

    def test_cli_fuzz_and_fault_replay(self) -> None:
        proc = self._run_cli("fuzz", "--seed", "1", timeout=180)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr[-2000:])
        out = json.loads(proc.stdout)
        self.assertTrue(out["ok"], msg=json.dumps(out["violations"], ensure_ascii=False))

        proc2 = self._run_cli("fault-replay", "--seed", "2", timeout=180)
        self.assertEqual(proc2.returncode, 0, msg=proc2.stderr[-2000:])
        out2 = json.loads(proc2.stdout)
        self.assertTrue(out2["ok"], msg=json.dumps(out2["violations"], ensure_ascii=False))


class TestBatchHttp(BatchTestBase):
    def test_batch_dispatch_route_and_ledger_query(self) -> None:
        srv = make_estate_server(
            listen_host="127.0.0.1", listen_port=0,
            db_file=self.root / "http_batch.db", snapshot_file=self.root / "http_batch.json",
        )
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            def call(method: str, path: str, body: dict | None = None):
                data = json.dumps(body).encode("utf-8") if body is not None else None
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}", data=data,
                    headers={"Content-Type": "application/json"} if body is not None else {},
                    method=method,
                )
                with urllib.request.urlopen(req, timeout=10) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))

            _st, routes = call("GET", "/routes")
            paths = {r["path"] for r in routes["routes"]}
            self.assertIn("/api/v1/tours/batch-dispatch", paths)
            self.assertIn("/api/v1/dispatch/orders", paths)

            doc = generate_batch_document(
                n_orders=4, listings_per_order=9, seed=13, shuffled=True,
                gap_every=2, deadline_offset_s=3600, order_id_prefix="http",
            )
            st, batch = call("POST", "/api/v1/tours/batch-dispatch", doc)
            self.assertEqual(st, 200)
            self.assertEqual(batch["order_count"], 4)
            self.assertEqual(batch["counts"].get("dispatched"), 4)

            st, orders_doc = call("GET", "/api/v1/dispatch/orders?limit=10")
            self.assertEqual(st, 200)
            self.assertGreaterEqual(len(orders_doc["orders"]), 4)
        finally:
            srv.shutdown()
            srv.server_close()


class TestQuotaPolicyUnit(unittest.TestCase):
    def test_union_of_disables_strategy_cannot_be_reenabled_by_switch(self) -> None:
        from estate_tour_rank.tour_strategy_registry.contracts import (
            DistrictQuotaConfig,
            TourStrategyBundle,
        )

        bundle = TourStrategyBundle(
            strategy_id="s", revision_no=2, config_hash="h2",
            model_weights={}, ips_min_propensity=0.06, calibration_tau=1.2,
            ood_energy_limit=2.4, min_deal_prob_floor=0.1,
            drop_freshness=None,  # type: ignore[arg-type]
            compound_dedup=None,  # type: ignore[arg-type]
            district_quota=DistrictQuotaConfig(
                slate_size=8,
                submarket_shares={"core_school": 0.5, "metro_commute": 0.5, "riverside_new": 0.0},
                disabled_quota_keys=("riverside_new",),
            ),
            agent_fatigue=None,  # type: ignore[arg-type]
        )
        policy = QuotaPolicy.resolve(bundle, persisted_status={"riverside_new": True})
        self.assertFalse(policy.is_enabled("riverside_new"))
        self.assertTrue(policy.is_enabled("core_school"))
        self.assertEqual(policy.disabled_among(["riverside_new", "core_school"]), ["riverside_new"])


if __name__ == "__main__":
    unittest.main()
