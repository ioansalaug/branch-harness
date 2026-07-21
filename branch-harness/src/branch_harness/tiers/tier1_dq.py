"""Tier 1 — deterministic data quality. SQL assertions from the contract, run on the
materialized branch table via DuckDB (§7): not-null, uniqueness, allowed-values.

Each failing rule also carries a small ``offending`` sample (the actual rows that tripped
it), so the live tracer / evidence can show *which* rows failed, not just how many."""

from __future__ import annotations

import duckdb
import pyarrow as pa

from ..contract import Contract
from ..models import TierResult

_SAMPLE = 8  # max offending rows captured per rule


def _rows(con, sql: str, params=None) -> list[dict]:
    res = con.execute(sql, params) if params else con.execute(sql)
    rows = res.fetch_arrow_table().to_pylist()
    for r in rows:
        for k, v in list(r.items()):
            if hasattr(v, "isoformat"):
                r[k] = v.isoformat()
    return rows


def run_tier1(branch_table: pa.Table, contract: Contract) -> TierResult:
    con = duckdb.connect()
    con.register("t", branch_table)
    checks: list[dict] = []
    offending: list[dict] = []
    passed = True

    for rule in contract.dq_rules:
        kind, col = rule["kind"], rule.get("column")
        check: dict = {"rule": rule["id"], "kind": kind, "ok": True}
        if kind == "not_null":
            bad = _rows(con, f'SELECT * FROM t WHERE "{col}" IS NULL LIMIT {_SAMPLE}')
            n = con.execute(f'SELECT count(*) FROM t WHERE "{col}" IS NULL').fetchone()[0]
            check.update(violations=int(n), ok=n == 0)
        elif kind == "unique":
            n = con.execute(
                f'SELECT count(*) FROM (SELECT "{col}" FROM t WHERE "{col}" IS NOT NULL '
                f'GROUP BY "{col}" HAVING count(*) > 1)'
            ).fetchone()[0]
            bad = _rows(
                con,
                f'SELECT * FROM t WHERE "{col}" IN '
                f'(SELECT "{col}" FROM t WHERE "{col}" IS NOT NULL GROUP BY "{col}" '
                f'HAVING count(*) > 1) ORDER BY "{col}" LIMIT {_SAMPLE}',
            )
            check.update(duplicate_groups=int(n), ok=n == 0)
        elif kind == "allowed_values":
            allowed = rule["values"]
            placeholders = ", ".join(["?"] * len(allowed))
            bad = _rows(
                con,
                f'SELECT * FROM t WHERE "{col}" IS NOT NULL AND "{col}" NOT IN '
                f'({placeholders}) LIMIT {_SAMPLE}',
                allowed,
            )
            n = con.execute(
                f'SELECT count(*) FROM t WHERE "{col}" IS NOT NULL AND "{col}" NOT IN '
                f'({placeholders})',
                allowed,
            ).fetchone()[0]
            check.update(violations=int(n), ok=n == 0)
        else:
            check["note"] = "unsupported-skipped"
            checks.append(check)
            continue

        if not check["ok"]:
            offending.extend(bad)
        checks.append(check)
        passed = passed and check["ok"]

    con.close()
    failing = [c["rule"] for c in checks if not c["ok"]]
    # de-dup offending rows (a row can violate more than one rule)
    seen, uniq = set(), []
    for r in offending:
        key = tuple(sorted(r.items()))
        if key not in seen:
            seen.add(key)
            uniq.append(r)

    return TierResult(
        tier="tier1_deterministic_dq",
        passed=passed,
        checks=checks,
        detail="all DQ rules pass" if passed else f"failing rules: {', '.join(failing)}",
        offending=uniq[:_SAMPLE],
    )
