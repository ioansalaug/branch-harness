from branch_harness.policy import load_policy
from branch_harness.risk import compute_risk


def test_tier0_always_required_even_at_zero_risk():
    policy = load_policy()
    r = compute_risk(policy, tables_touched=0, row_delta=0,
                     schema_changed=False, sensitivity_pii_touched=False)
    assert "tier0_structural" in r.required_tiers


def test_low_risk_skips_statistical_tier():
    policy = load_policy()
    # Small change, no PII, no schema change -> below tier2 threshold (20).
    r = compute_risk(policy, tables_touched=1, row_delta=100,
                     schema_changed=False, sensitivity_pii_touched=False)
    assert "tier2_statistical" not in r.required_tiers
    assert "tier1_deterministic_dq" in r.required_tiers


def test_pii_touch_raises_score_and_enables_statistical_tier():
    policy = load_policy()
    r = compute_risk(policy, tables_touched=1, row_delta=2,
                     schema_changed=False, sensitivity_pii_touched=True)
    # weights: tables_touched=8, pii=25 -> 33 >= 20 -> tier2 required
    assert r.score >= 20
    assert "tier2_statistical" in r.required_tiers


def test_schema_change_dominates_and_caps():
    policy = load_policy()
    r = compute_risk(policy, tables_touched=5, row_delta=1_000_000,
                     schema_changed=True, sensitivity_pii_touched=True)
    assert r.score == policy.risk_cap  # capped at 100


def test_score_monotonic_in_row_delta():
    policy = load_policy()
    a = compute_risk(policy, tables_touched=1, row_delta=1000,
                     schema_changed=False, sensitivity_pii_touched=False)
    b = compute_risk(policy, tables_touched=1, row_delta=5000,
                     schema_changed=False, sensitivity_pii_touched=False)
    assert b.score > a.score
