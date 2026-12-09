"""Parsing and deterministic generation of mixed-batch dispatch documents."""

from __future__ import annotations

import random
from typing import Any, Iterable

from estate_tour_rank.tour_batch_dispatch.contracts import (
    BatchDispatchError,
    BatchOrderSpec,
    QuotaUsage,
)

# Pipeline-known pool keys that are copied through verbatim.
_POOL_KEYS = (
    "trace_req_id",
    "now_ts",
    "slate_size",
    "booked_listing_ids",
    "listings",
)
_ORDER_META_KEYS = (
    "order_id",
    "batch_id",
    "store_id",
    "strategy_id",
    "deadline_ts",
    "deadline_offset_s",
    "quota_usage",
    "quota_requirements",
    "quota_status",
    "empty",
    "is_empty",
    "position",
    "batch_position",
    "input_index",
)


def _extract_pool_doc(raw_order: dict[str, Any], batch_now_ts: int, batch_trace_prefix: str) -> dict[str, Any]:
    """Build the standalone-pool document consumed by the ranking pipeline.

    The pipeline only reads raw payloads (``ListingCandidate.from_raw`` copies the
    scalar fields into frozen dataclasses), so the listing structures are shared by
    reference rather than deep-copied — this keeps the 100-order hot path and the
    tracemalloc working set small.
    """
    if isinstance(raw_order.get("order"), dict):
        inner = dict(raw_order["order"])
        meta = {k: v for k, v in raw_order.items() if k != "order"}
        merged = dict(inner)
        for key, value in meta.items():
            merged.setdefault(key, value)
        raw_order = merged
    pool: dict[str, Any] = {}
    for key in _POOL_KEYS:
        if key in raw_order:
            pool[key] = raw_order[key]
    if not isinstance(pool.get("listings"), list):
        raise BatchDispatchError("Batch order must contain a 'listings' list")
    if not isinstance(pool.get("booked_listing_ids", []), list):
        raise BatchDispatchError("booked_listing_ids must be a list")
    if "now_ts" not in pool:
        pool["now_ts"] = int(raw_order.get("now_ts", batch_now_ts))
    if "trace_req_id" not in pool or not pool["trace_req_id"]:
        pool["trace_req_id"] = str(raw_order.get("trace_req_id") or raw_order.get("order_id") or batch_trace_prefix)
    return pool


def _parse_explicit_quota_usage(raw_order: dict[str, Any]) -> tuple[QuotaUsage, ...]:
    usage: list[QuotaUsage] = []
    for field_name in ("quota_usage", "quota_requirements"):
        rows = raw_order.get(field_name)
        if not rows:
            continue
        if isinstance(rows, dict):
            rows = [{"quota_key": k, "units": v} for k, v in rows.items()]
        if not isinstance(rows, list):
            raise BatchDispatchError(f"{field_name} must be a list or mapping")
        for row in rows:
            if isinstance(row, QuotaUsage):
                usage.append(row)
            elif isinstance(row, dict):
                key = str(row.get("quota_key") or row.get("key") or row.get("submarket") or "")
                if not key:
                    raise BatchDispatchError("Quota usage row missing quota_key")
                units = int(row.get("units", row.get("slots", 1)))
                scope = str(row.get("quota_scope", "submarket"))
                usage.append(QuotaUsage(quota_key=key, units=max(0, units), quota_scope=scope))
            else:
                raise BatchDispatchError("Unsupported quota usage row")
    # De-duplicate by (scope, key) keeping the largest declared units.
    merged: dict[tuple[str, str], QuotaUsage] = {}
    for item in usage:
        tag = (item.quota_scope, item.quota_key)
        if tag not in merged or item.units > merged[tag].units:
            merged[tag] = item
    return tuple(sorted(merged.values(), key=lambda q: (q.quota_scope, q.quota_key)))


def parse_batch_document(batch_doc: dict[str, Any]) -> tuple[str, str, int, dict[str, bool] | None, list[BatchOrderSpec]]:
    """Normalize a mixed-batch document into ordered ``BatchOrderSpec`` values.

    Empty/``None``/``{"empty": true}`` entries become ``is_empty=True`` placeholders so
    that "乱序混批夹空位" is represented explicitly and never shifts identity of later
    orders.  The returned list preserves the document's slot order.
    """
    if not isinstance(batch_doc, dict):
        raise BatchDispatchError("Batch document must be a JSON object")
    batch_id = str(batch_doc.get("batch_id") or "batch-adhoc")
    strategy_id = str(batch_doc.get("strategy_id") or "urban_buyer_primary")
    batch_now_ts = int(batch_doc.get("now_ts") or batch_doc.get("dispatch_now_ts") or 0)
    batch_quota_overrides = batch_doc.get("quota_status")
    quota_overrides: dict[str, bool] | None = None
    if isinstance(batch_quota_overrides, dict):
        quota_overrides = {str(k): bool(v) for k, v in batch_quota_overrides.items()}

    raw_orders = batch_doc.get("orders", batch_doc.get("tour_orders", []))
    if isinstance(raw_orders, dict):
        raw_orders = [dict(v, order_id=k) if isinstance(v, dict) else v for k, v in raw_orders.items()]
    if not isinstance(raw_orders, list):
        raise BatchDispatchError("Batch document must contain an 'orders' list")

    specs: list[BatchOrderSpec] = []
    seen_ids: set[str] = set()
    for index, raw in enumerate(raw_orders):
        if raw is None:
            specs.append(
                BatchOrderSpec(
                    order_id=f"__empty_slot_{index}",
                    input_index=index,
                    pool_doc={},
                    batch_id=batch_id,
                    strategy_id=strategy_id,
                    is_empty=True,
                    empty_marker=True,
                )
            )
            continue
        if not isinstance(raw, dict):
            raise BatchDispatchError(f"Order slot {index} must be an object or null")
        if raw.get("empty") is True or raw.get("is_empty") is True or (
            not raw.get("order_id") and not raw.get("listings") and not isinstance(raw.get("order"), dict)
        ):
            specs.append(
                BatchOrderSpec(
                    order_id=str(raw.get("order_id") or f"__empty_slot_{index}"),
                    input_index=int(raw.get("position", raw.get("batch_position", index)) or index),
                    pool_doc={},
                    batch_id=batch_id,
                    strategy_id=strategy_id,
                    is_empty=True,
                    empty_marker=True,
                    raw=raw,
                )
            )
            continue

        order_id = str(
            raw.get("order_id")
            or raw.get("tour_order_id")
            or raw.get("id")
            or raw.get("trace_req_id")
            or f"order-slot-{index}"
        ).strip()
        if not order_id:
            order_id = f"order-slot-{index}"
        if order_id in seen_ids:
            raise BatchDispatchError(f"Duplicate order_id in batch document: {order_id}")
        seen_ids.add(order_id)

        pool_doc = _extract_pool_doc(raw, batch_now_ts=batch_now_ts, batch_trace_prefix=f"{batch_id}-{order_id}")
        order_now_ts = int(pool_doc.get("now_ts", batch_now_ts) or 0)
        order_quota_overrides: dict[str, bool] = {}
        if isinstance(raw.get("quota_status"), dict):
            order_quota_overrides = {str(k): bool(v) for k, v in raw["quota_status"].items()}
        specs.append(
            BatchOrderSpec(
                order_id=order_id,
                input_index=int(raw.get("position", raw.get("batch_position", index)) or index),
                pool_doc=pool_doc,
                store_id=str(raw.get("store_id") or raw.get("shop_id") or "store_default"),
                batch_id=batch_id,
                strategy_id=str(raw.get("strategy_id") or strategy_id),
                deadline_ts=(int(raw["deadline_ts"]) if raw.get("deadline_ts") is not None else None),
                deadline_offset_s=(
                    int(raw["deadline_offset_s"]) if raw.get("deadline_offset_s") is not None else None
                ),
                order_now_ts=order_now_ts,
                explicit_quota_usage=_parse_explicit_quota_usage(raw),
                quota_overrides=order_quota_overrides,
                raw=raw,
            )
        )

    return batch_id, strategy_id, batch_now_ts, quota_overrides, specs


# --- Deterministic workload generation for bench / fuzz --------------------------

_SUBMARKETS = ("core_school", "metro_commute", "riverside_new")
_AGENTS = ("ag_chen", "ag_lin", "ag_zhou", "ag_wu", "ag_sun", "ag_zhao")
_FLOORS = ("low", "mid", "high")
_COMPOUNDS = ("cmp_jinyang", "cmp_century_park", "cmp_lianyang", "cmp_qiantan", "cmp_sanlin", "cmp_huamu")


def generate_listing(index: int, rng: random.Random, now_ts: int = 1733400000) -> dict[str, Any]:
    """Generate one finite, schema-valid listing with deterministic variation."""
    sub = _SUBMARKETS[index % len(_SUBMARKETS)]
    drop_active = rng.random() < 0.72
    if drop_active:
        drop_ts = now_ts - rng.randint(0, 6 * 86400)
        expiry = drop_ts + rng.randint(1, 9) * 86400
        drop_pct = round(rng.uniform(0.02, 0.10), 4)
    else:
        drop_ts, expiry, drop_pct = 0, 0, 0.0
    return {
        "listing_id": f"gen_apt_{index:05d}",
        "compound_id": _COMPOUNDS[index % len(_COMPOUNDS)],
        "submarket": sub,
        "agent_id": _AGENTS[index % len(_AGENTS)],
        "floor_band": _FLOORS[index % len(_FLOORS)],
        "verified": rng.random() > 0.06,
        "drop_ts": drop_ts,
        "drop_expiry_ts": expiry,
        "price_drop_pct": drop_pct,
        "click_pos": rng.randint(1, 12),
        "historical_tour_ctr": round(rng.uniform(0.12, 0.34), 4),
        "school_district_score": round(rng.uniform(0.62, 0.96), 4),
        "price_per_sqm_edge": round(rng.uniform(0.66, 0.92), 4),
        "layout_fit": round(rng.uniform(0.68, 0.93), 4),
        "transit_access": round(rng.uniform(0.66, 0.95), 4),
        "commute_km": round(rng.uniform(1.5, 6.5), 2),
    }


def generate_batch_document(
    n_orders: int = 100,
    listings_per_order: int = 12,
    seed: int = 20261209,
    *,
    batch_id: str | None = None,
    now_ts: int = 1733400000,
    deadline_offset_s: int | None = 3600,
    shuffled: bool = True,
    gap_every: int = 0,
    store_count: int = 6,
    order_id_prefix: str = "bench",
    inject_deadline_pressure: bool = False,
) -> dict[str, Any]:
    """Build a deterministic 100-order-class mixed batch with shuffled slots and gaps.

    Each order gets its own listing id namespace so cross-order state can never alias.
    When ``inject_deadline_pressure`` is set, every 17th order gets a past deadline to
    exercise the deadline admission path.
    """
    rng = random.Random(seed)
    orders: list[dict[str, Any] | None] = []
    for i in range(n_orders):
        base = i * listings_per_order
        listings = [generate_listing(base + j, rng, now_ts=now_ts) for j in range(listings_per_order)]
        # Give each order a couple of booked labels for meaningful trace metrics.
        booked = [listings[k]["listing_id"] for k in range(0, min(4, listings_per_order), 2)]
        order: dict[str, Any] = {
            "order_id": f"{order_id_prefix}-order-{i:04d}",
            "store_id": f"store_{i % store_count:02d}",
            "trace_req_id": f"{order_id_prefix}-trace-{i:04d}",
            "now_ts": now_ts + rng.randint(-3600, 3600),
            "slate_size": min(8, listings_per_order),
            "booked_listing_ids": booked,
            "listings": listings,
        }
        if deadline_offset_s is not None:
            if inject_deadline_pressure and i % 17 == 0:
                order["deadline_offset_s"] = -600
            else:
                order["deadline_offset_s"] = deadline_offset_s
        orders.append(order)
        if gap_every and (i + 1) % gap_every == 0:
            orders.append(None)
    if shuffled:
        rng.shuffle(orders)
    return {
        "batch_id": batch_id or f"{order_id_prefix}-batch-{seed}",
        "strategy_id": "urban_buyer_primary",
        "now_ts": now_ts,
        "dispatch_now_ts": now_ts,
        "orders": orders,
    }


def iter_order_docs(batch_doc: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Yield only the real order pool documents (skipping gaps) for baseline loops."""
    for slot in batch_doc.get("orders", []):
        if isinstance(slot, dict) and slot.get("empty") is not True and slot.get("listings"):
            yield slot
