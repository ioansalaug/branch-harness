"""Tier 0 — structural. Schema diff of branch table vs. the data contract (§7)."""

from __future__ import annotations

import pyarrow as pa

from ..contract import Contract
from ..models import TierResult

# Iceberg logical type -> the Arrow types PyIceberg materializes them as.
_EXPECTED_ARROW = {
    "long": {"int64"},
    "int": {"int32"},
    "string": {"string", "large_string"},
    "double": {"double"},
    "boolean": {"bool"},
    "timestamp": {"timestamp[us]", "timestamp[us, tz=UTC]"},
    "date": {"date32[day]"},
}


def run_tier0(branch_table: pa.Table, contract: Contract) -> TierResult:
    checks: list[dict] = []
    actual = {f.name: str(f.type) for f in branch_table.schema}
    passed = True

    for col in contract.schema:
        name, itype = col["name"], col["type"]
        present = name in actual
        type_ok = present and actual[name] in _EXPECTED_ARROW.get(itype, set())
        ok = present and type_ok
        passed = passed and ok
        checks.append(
            {
                "column": name,
                "expected_type": itype,
                "actual_type": actual.get(name, "<missing>"),
                "present": present,
                "type_ok": type_ok,
                "ok": ok,
            }
        )

    # Extra columns not in the contract are a structural violation too.
    contract_cols = {c["name"] for c in contract.schema}
    extras = [c for c in actual if c not in contract_cols]
    if extras:
        passed = False
        checks.append({"extra_columns": extras, "ok": False})

    return TierResult(
        tier="tier0_structural",
        passed=passed,
        checks=checks,
        detail="schema conforms to contract" if passed else "schema diverges from contract",
    )
