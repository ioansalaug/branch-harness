"""Tier 2 — statistical. Compares the branch table against `main` (§7): null-rate shift,
categorical distribution drift (L1), and volume anomaly. Thresholds come from the rule
store's ``tier2_statistical`` block."""

from __future__ import annotations

from collections import Counter

import pyarrow as pa
import pyarrow.compute as pc

from ..contract import Contract
from ..models import TierResult


def _null_rate(table: pa.Table, col: str) -> float:
    if table.num_rows == 0:
        return 0.0
    return pc.sum(pc.is_null(table[col])).as_py() / table.num_rows


def _distribution(table: pa.Table, col: str) -> dict[str, float]:
    total = table.num_rows or 1
    counts = Counter(v.as_py() for v in table[col] if v.as_py() is not None)
    return {k: c / total for k, c in counts.items()}


def _l1(a: dict[str, float], b: dict[str, float]) -> float:
    keys = set(a) | set(b)
    return sum(abs(a.get(k, 0.0) - b.get(k, 0.0)) for k in keys)


def run_tier2(
    branch_table: pa.Table, main_table: pa.Table, contract: Contract, thresholds: dict
) -> TierResult:
    checks: list[dict] = []
    passed = True

    null_max = thresholds.get("null_rate_abs_increase_max", 0.02)
    for col in contract.columns():
        b_null, m_null = _null_rate(branch_table, col), _null_rate(main_table, col)
        inc = b_null - m_null
        ok = inc <= null_max
        passed = passed and ok
        checks.append(
            {"check": "null_rate", "column": col, "main": round(m_null, 4),
             "branch": round(b_null, 4), "abs_increase": round(inc, 4), "ok": ok}
        )

    # Distribution drift on the first allowed_values (categorical) column, if any.
    cat_cols = [r["column"] for r in contract.dq_rules if r["kind"] == "allowed_values"]
    l1_max = thresholds.get("distribution_l1_max", 0.6)
    for col in cat_cols:
        drift = _l1(_distribution(branch_table, col), _distribution(main_table, col))
        ok = drift <= l1_max
        passed = passed and ok
        checks.append(
            {"check": "distribution_l1", "column": col, "l1": round(drift, 4),
             "threshold": l1_max, "ok": ok}
        )

    # Volume anomaly: branch row count vs main.
    vol_max = thresholds.get("volume_multiplier_max", 10.0)
    mult = (branch_table.num_rows / main_table.num_rows) if main_table.num_rows else float("inf")
    ok = mult <= vol_max
    passed = passed and ok
    checks.append(
        {"check": "volume_multiplier", "main_rows": main_table.num_rows,
         "branch_rows": branch_table.num_rows, "multiplier": round(mult, 3),
         "threshold": vol_max, "ok": ok}
    )

    return TierResult(
        tier="tier2_statistical",
        passed=passed,
        checks=checks,
        detail="within statistical tolerances" if passed else "statistical drift detected",
    )
