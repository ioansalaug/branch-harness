"""Tier 1 — deterministic data quality. SQL assertions from the contract, run on the
materialized branch table via DuckDB (§7): not-null, uniqueness, allowed-values."""

from __future__ import annotations

import duckdb
import pyarrow as pa

from ..contract import Contract
from ..models import TierResult


def run_tier1(branch_table: pa.Table, contract: Contract) -> TierResult:
    con = duckdb.connect()
    con.register("t", branch_table)
    checks: list[dict] = []
    passed = True

    for rule in contract.dq_rules:
        kind, col = rule["kind"], rule.get("column")
        if kind == "not_null":
            n = con.execute(f'SELECT count(*) FROM t WHERE "{col}" IS NULL').fetchone()[0]
            ok = n == 0
            checks.append({"rule": rule["id"], "kind": kind, "violations": int(n), "ok": ok})
        elif kind == "unique":
            n = con.execute(
                f'SELECT count(*) FROM (SELECT "{col}" FROM t WHERE "{col}" IS NOT NULL '
                f'GROUP BY "{col}" HAVING count(*) > 1)'
            ).fetchone()[0]
            ok = n == 0
            checks.append({"rule": rule["id"], "kind": kind, "duplicate_groups": int(n), "ok": ok})
        elif kind == "allowed_values":
            allowed = rule["values"]
            placeholders = ", ".join(["?"] * len(allowed))
            n = con.execute(
                f'SELECT count(*) FROM t WHERE "{col}" IS NOT NULL AND "{col}" NOT IN ({placeholders})',
                allowed,
            ).fetchone()[0]
            ok = n == 0
            checks.append({"rule": rule["id"], "kind": kind, "violations": int(n), "ok": ok})
        else:
            checks.append({"rule": rule["id"], "kind": kind, "ok": True, "note": "unsupported-skipped"})
            continue
        passed = passed and ok

    con.close()
    failing = [c["rule"] for c in checks if not c["ok"]]
    return TierResult(
        tier="tier1_deterministic_dq",
        passed=passed,
        checks=checks,
        detail="all DQ rules pass" if passed else f"failing rules: {', '.join(failing)}",
    )
