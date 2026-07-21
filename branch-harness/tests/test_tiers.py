import datetime as dt

import pyarrow as pa

from branch_harness.contract import load_contract
from branch_harness.policy import load_policy
from branch_harness.tiers import run_tier0, run_tier1, run_tier2


def _make(rows):
    contract = load_contract("customers")
    schema = contract.arrow_schema()
    cols = {c: [] for c in contract.columns()}
    for r in rows:
        for c in contract.columns():
            cols[c].append(r[c])
    return pa.table(cols, schema=schema), contract


def _row(i, country="US", email=None, name=None):
    return {"id": i, "name": name or f"n{i}", "email": email or f"e{i}@x.io",
            "country": country, "signup_ts": dt.datetime(2026, 1, 1) + dt.timedelta(days=i)}


def test_tier0_passes_on_conformant_schema():
    t, c = _make([_row(1), _row(2)])
    assert run_tier0(t, c).passed


def test_tier1_flags_duplicate_ids():
    t, c = _make([_row(1), _row(1)])
    res = run_tier1(t, c)
    assert not res.passed
    assert any(chk["rule"] == "id_unique" and not chk["ok"] for chk in res.checks)


def test_tier1_flags_disallowed_country():
    t, c = _make([_row(1, country="ZZ")])
    res = run_tier1(t, c)
    assert not res.passed
    assert any(chk["rule"] == "country_allowed" and not chk["ok"] for chk in res.checks)


def test_tier1_passes_clean_data():
    t, c = _make([_row(1), _row(2), _row(3)])
    assert run_tier1(t, c).passed


def test_tier2_flags_volume_anomaly():
    main, c = _make([_row(1)])
    branch, _ = _make([_row(i) for i in range(1, 30)])  # 29x volume vs 1
    policy = load_policy()
    res = run_tier2(branch, main, c, policy.tier2_thresholds)
    assert not res.passed
    assert any(chk["check"] == "volume_multiplier" and not chk["ok"] for chk in res.checks)


def test_tier2_passes_small_consistent_change():
    main, c = _make([_row(i) for i in range(1, 11)])
    branch, _ = _make([_row(i) for i in range(1, 13)])  # +2 rows, same distribution
    policy = load_policy()
    assert run_tier2(branch, main, c, policy.tier2_thresholds).passed
