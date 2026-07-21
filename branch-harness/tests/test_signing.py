import tempfile

from branch_harness import signing
from branch_harness.models import (
    Decision,
    RiskScore,
    TierResult,
    Verdict,
)


def _verdict() -> Verdict:
    return Verdict(
        task_id="t1", branch="agent/t1", head_hash="deadbeef", decision=Decision.PASS,
        rule_version="v1",
        risk=RiskScore(score=33.0, tables_touched=1, row_delta=2, schema_changed=False,
                       sensitivity_pii_touched=True, required_tiers=["tier0_structural"]),
        tier_results=[TierResult(tier="tier0_structural", passed=True)],
        evidence_hash="abc123",
    )


def test_sign_and_verify_roundtrip():
    with tempfile.TemporaryDirectory() as d:
        v = _verdict()
        v.runner_signature = signing.sign(d, "runner", v.signing_bytes())
        assert signing.verify(d, "runner", v.signing_bytes(), v.runner_signature)


def test_tampered_verdict_fails_verification():
    with tempfile.TemporaryDirectory() as d:
        v = _verdict()
        v.runner_signature = signing.sign(d, "runner", v.signing_bytes())
        # Flip the decision without re-signing (a forged PASS).
        v.decision = Decision.FAIL
        assert not signing.verify(d, "runner", v.signing_bytes(), v.runner_signature)


def test_wrong_key_name_fails_verification():
    with tempfile.TemporaryDirectory() as d:
        v = _verdict()
        sig = signing.sign(d, "runner", v.signing_bytes())
        # A different key (orchestrator) must not verify the runner's signature.
        assert not signing.verify(d, "orchestrator", v.signing_bytes(), sig)
