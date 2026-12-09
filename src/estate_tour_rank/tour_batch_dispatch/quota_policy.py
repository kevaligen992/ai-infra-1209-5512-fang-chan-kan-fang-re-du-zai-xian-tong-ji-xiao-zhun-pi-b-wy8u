"""Quota enablement policy for mixed-batch dispatch admission.

A quota line (typically a submarket slot pool from ``DistrictQuotaConfig``) can be
disabled by a strategy rollback, by an explicit batch override, or by an operational
switch persisted in ``tour_quota_status``.  The dispatcher resolves the effective
policy at commit time *inside* the ledger transaction so a concurrent rollback can
never let a disabled quota line be booked into a new ranking ledger.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from estate_tour_rank.tour_strategy_registry.contracts import TourStrategyBundle


@dataclass(frozen=True)
class QuotaPolicy:
    """Effective enabled/disabled state of quota keys for one dispatch decision.

    Disable sources are combined as a **union**: a quota disabled by the rolled-back
    strategy can never be re-enabled by a stale operational switch or batch flag.  An
    explicit ``enabled=True`` override therefore cannot clear a strategy-level disable;
    it only reflects the default state when no disable rule fires.
    """

    enabled: dict[str, bool] = field(default_factory=dict)
    disabled_keys: frozenset[str] = frozenset()
    sources: tuple[str, ...] = ()

    def is_enabled(self, quota_key: str) -> bool:
        # Unknown quota keys are not governed by any disable rule and remain usable
        # (the legacy M4 allocator also grants unknown submarkets the requested cap).
        return str(quota_key) not in self.disabled_keys

    def disabled_among(self, quota_keys: Iterable[str]) -> list[str]:
        return sorted({str(k) for k in quota_keys if not self.is_enabled(k)})

    @classmethod
    def resolve(
        cls,
        bundle: TourStrategyBundle | None,
        *,
        persisted_status: dict[str, bool] | None = None,
        batch_overrides: dict[str, bool] | None = None,
        extra_disabled: Iterable[str] = (),
    ) -> "QuotaPolicy":
        known: dict[str, bool] = {}
        disabled: set[str] = set()
        sources: list[str] = []
        if bundle is not None:
            cfg = bundle.district_quota
            for key, share in cfg.submarket_shares.items():
                known[str(key)] = float(share) > 0.0
            for key, line in cfg.quota_lines.items():
                if isinstance(line, dict) and "enabled" in line:
                    known[str(key)] = bool(line["enabled"])
            strategy_disabled = set(cfg.disabled_quota_keys)
            for key, share in cfg.submarket_shares.items():
                if float(share) <= 0.0:
                    strategy_disabled.add(str(key))
            for key, line in cfg.quota_lines.items():
                if isinstance(line, dict) and line.get("enabled") is False:
                    strategy_disabled.add(str(key))
            disabled |= strategy_disabled
            if strategy_disabled or cfg.quota_lines:
                sources.append(f"strategy:{bundle.revision_no}:{bundle.config_hash[:12]}")
        if persisted_status:
            for key, enabled in persisted_status.items():
                known[str(key)] = bool(enabled)
                if not enabled:
                    disabled.add(str(key))
            sources.append("quota_status_table")
        if batch_overrides:
            for key, enabled in batch_overrides.items():
                known[str(key)] = bool(enabled)
                if not enabled:
                    disabled.add(str(key))
            sources.append("batch_overrides")
        for key in extra_disabled:
            disabled.add(str(key))
        for key in disabled:
            known[key] = False
        return cls(
            enabled=dict(sorted(known.items())),
            disabled_keys=frozenset(disabled),
            sources=tuple(sources),
        )


def quota_usage_from_ranking(ranking: dict[str, Any], explicit: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    """Derive consumed quota units from a pipeline result.

    Explicit per-order quota declarations win; otherwise the final slate's
    ``submarket_counts`` are the consumed district quota units.
    """
    if explicit:
        return [
            {"quota_key": q.quota_key, "units": int(q.units), "quota_scope": q.quota_scope}
            for q in explicit
            if int(q.units) > 0
        ]
    counts = ranking.get("submarket_counts") or {}
    return [
        {"quota_key": str(key), "units": int(units), "quota_scope": "submarket"}
        for key, units in sorted(counts.items())
        if int(units) > 0
    ]
