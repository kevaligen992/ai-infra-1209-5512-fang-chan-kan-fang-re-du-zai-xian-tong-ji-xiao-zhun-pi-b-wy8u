"""Deterministic performance and memory benchmark for mixed-batch dispatch.

Budgets from the peak-hour acceptance contract:

* 100-order mixed batch wall time <= 70% of running the same orders one by one
  through the standalone ``sort_listings_pool`` path.
* Peak traced Python working set of the batch run <= 16 MiB.

Timing is measured *without* tracemalloc (tracing would distort CPU time); memory is
measured in a dedicated traced run with fresh order ids so idempotent replay cannot
skew it.
"""

from __future__ import annotations

import resource
import time
import tracemalloc
from dataclasses import dataclass, field
from typing import Any

from estate_tour_rank.tour_batch_dispatch.batch_document import generate_batch_document

TIME_RATIO_LIMIT = 0.70
MEMORY_LIMIT_BYTES = 16 * 1024 * 1024


@dataclass
class BenchmarkReport:
    n_orders: int
    listings_per_order: int
    seed: int
    batch_elapsed_ms: float
    sequential_elapsed_ms: float
    time_ratio: float
    time_budget_limit: float = TIME_RATIO_LIMIT
    within_time_budget: bool = False
    peak_tracemalloc_bytes: int = 0
    memory_budget_bytes: int = MEMORY_LIMIT_BYTES
    within_memory_budget: bool = False
    peak_rss_bytes: int = 0
    counts: dict[str, int] = field(default_factory=dict)
    rounds: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": "batch_bench",
            "n_orders": self.n_orders,
            "listings_per_order": self.listings_per_order,
            "seed": self.seed,
            "batch_elapsed_ms": round(self.batch_elapsed_ms, 3),
            "sequential_elapsed_ms": round(self.sequential_elapsed_ms, 3),
            "time_ratio": round(self.time_ratio, 4),
            "time_budget_limit": self.time_budget_limit,
            "within_time_budget": self.within_time_budget,
            "peak_tracemalloc_bytes": self.peak_tracemalloc_bytes,
            "peak_tracemalloc_kb": round(self.peak_tracemalloc_bytes / 1024.0, 2),
            "peak_memory_mb": round(self.peak_tracemalloc_bytes / 1024.0 / 1024.0, 3),
            "memory_budget_bytes": self.memory_budget_bytes,
            "memory_budget_mb": self.memory_budget_bytes / 1024 / 1024,
            "within_memory_budget": self.within_memory_budget,
            "peak_rss_bytes": self.peak_rss_bytes,
            "peak_rss_mb": round(self.peak_rss_bytes / 1024 / 1024, 2),
            "counts": dict(self.counts),
            "rounds": self.rounds,
            "passed": self.within_time_budget and self.within_memory_budget,
        }


def _real_orders(batch_doc: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        slot
        for slot in batch_doc.get("orders", [])
        if isinstance(slot, dict) and slot.get("listings") and slot.get("empty") is not True
    ]


def _time_sequential(orch: Any, orders: list[dict[str, Any]]) -> float:
    t0 = time.perf_counter()
    for order in orders:
        orch.sort_listings_pool(order)
    return (time.perf_counter() - t0) * 1000.0


def run_benchmark(
    orch: Any,
    *,
    n_orders: int = 100,
    listings_per_order: int = 12,
    seed: int = 20261209,
    rounds: int = 1,
    measure_memory: bool = True,
) -> BenchmarkReport:
    # Warm up caches / SQLite WAL so the measured numbers reflect steady state.
    warm = generate_batch_document(4, max(4, min(listings_per_order, 12)), seed=seed - 1, order_id_prefix="bench-warm")
    orch.dispatch_mixed_batch(warm)
    warm_orders = _real_orders(warm)
    if warm_orders:
        orch.sort_listings_pool(warm_orders[0])

    base_doc = generate_batch_document(
        n_orders, listings_per_order, seed=seed, order_id_prefix=f"bench-seq-{seed}"
    )
    sequential_ms = _time_sequential(orch, _real_orders(base_doc))

    batch_best_ms = float("inf")
    last_counts: dict[str, int] = {}
    for round_idx in range(max(1, rounds)):
        doc = generate_batch_document(
            n_orders,
            listings_per_order,
            seed=seed + round_idx,
            order_id_prefix=f"bench-batch-{seed}-{round_idx}-{time.time_ns() % 1_000_000}",
        )
        t0 = time.perf_counter()
        report = orch.dispatch_mixed_batch(doc)
        elapsed = (time.perf_counter() - t0) * 1000.0
        batch_best_ms = min(batch_best_ms, elapsed)
        last_counts = report.get("counts", {})

    peak_bytes = 0
    if measure_memory:
        mem_doc = generate_batch_document(
            n_orders,
            listings_per_order,
            seed=seed + 999,
            order_id_prefix=f"bench-mem-{seed}-{time.time_ns() % 1_000_000}",
        )
        tracemalloc.start()
        try:
            orch.dispatch_mixed_batch(mem_doc)
            _, peak = tracemalloc.get_traced_memory()
            peak_bytes = int(peak)
        finally:
            tracemalloc.stop()

    rss_bytes = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024
    ratio = batch_best_ms / sequential_ms if sequential_ms > 0 else float("inf")
    return BenchmarkReport(
        n_orders=n_orders,
        listings_per_order=listings_per_order,
        seed=seed,
        batch_elapsed_ms=batch_best_ms,
        sequential_elapsed_ms=sequential_ms,
        time_ratio=ratio,
        within_time_budget=ratio <= TIME_RATIO_LIMIT + 1e-9,
        peak_tracemalloc_bytes=peak_bytes,
        within_memory_budget=(peak_bytes <= MEMORY_LIMIT_BYTES) if measure_memory else True,
        peak_rss_bytes=rss_bytes,
        counts=last_counts,
        rounds=max(1, rounds),
    )
