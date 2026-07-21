"""Risk scoring (P6). The score is a function of the branch diff and estate metadata —
tables touched, row delta, schema change, sensitivity labels crossed — never of agent
self-assessment. The score selects how deep the tiers run."""

from __future__ import annotations

from .models import RiskScore
from .policy import GatePolicy

_TIER_KEYS = ["tier0_structural", "tier1_deterministic_dq", "tier2_statistical"]


def compute_risk(
    policy: GatePolicy,
    *,
    tables_touched: int,
    row_delta: int,
    schema_changed: bool,
    sensitivity_pii_touched: bool,
) -> RiskScore:
    w = policy.risk_weights
    score = 0.0
    score += w.get("tables_touched", 0) * tables_touched
    score += w.get("row_delta_per_1k", 0) * (abs(row_delta) / 1000.0)
    score += w.get("schema_changed", 0) * (1 if schema_changed else 0)
    score += w.get("sensitivity_pii_touched", 0) * (1 if sensitivity_pii_touched else 0)
    score = min(score, policy.risk_cap)

    required = [t for t in _TIER_KEYS if score >= policy.tier_thresholds.get(t, 0)]
    # Tier 0 always runs.
    if "tier0_structural" not in required:
        required.insert(0, "tier0_structural")

    return RiskScore(
        score=round(score, 2),
        tables_touched=tables_touched,
        row_delta=row_delta,
        schema_changed=schema_changed,
        sensitivity_pii_touched=sensitivity_pii_touched,
        required_tiers=required,
    )
