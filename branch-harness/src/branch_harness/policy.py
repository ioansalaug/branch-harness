"""Harness rule store (§3.7). Versioned gate policy loaded from rules/gate_policy.vN.json.

Every verdict records the rule version that judged it (P7). Amendment automation is
deferred (v2); v1 ships a single immutable ``v1`` policy.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from .config import get_settings


@dataclass
class GatePolicy:
    rule_version: str
    risk_weights: dict[str, float]
    risk_cap: float
    tier_thresholds: dict[str, float]
    tier2_thresholds: dict[str, float]
    require_all_required_tiers_pass: bool
    raw: dict


def load_policy(version: str = "v1") -> GatePolicy:
    path = Path(get_settings().project_root) / "rules" / f"gate_policy.{version}.json"
    data = json.loads(path.read_text())
    return GatePolicy(
        rule_version=data["rule_version"],
        risk_weights=data["risk_score"]["weights"],
        risk_cap=data["risk_score"].get("cap", 100),
        tier_thresholds=data["tier_thresholds"],
        tier2_thresholds=data.get("tier2_statistical", {}),
        require_all_required_tiers_pass=data["promotion"]["require_all_required_tiers_pass"],
        raw=data,
    )
