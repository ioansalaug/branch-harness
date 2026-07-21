"""Harness runner (§3.5) — evaluation plane, read-only, capability-limited (P5).

On a gate request: freeze the branch (revoke the write lease via KV + CAS the gate state),
verify the evaluated head is unchanged, compute a risk score from the diff (P6), execute
the required tiers against materialized branch state (P4), store an evidence bundle
(content-addressed, §4.4), and publish a signed verdict. The runner has NO merge capability.
"""

from __future__ import annotations

from . import signing
from .catalog import Catalog
from .config import Settings, get_settings
from .contract import load_contract
from .events import OnEvent, Phase, Status, StepEvent, StepKind, emit
from .evidence import EvidenceStore
from .fabric import SUBJ_GATE_VERDICTS, Fabric
from .models import Decision, GateRequest, GateState, TierResult, Verdict
from .policy import GatePolicy, load_policy
from .risk import compute_risk
from .tiers import run_tier0, run_tier1, run_tier2


class FreezeFailed(RuntimeError):
    pass


class Runner:
    def __init__(self, fabric: Fabric, catalog: Catalog, settings: Settings | None = None) -> None:
        self.fabric = fabric
        self.catalog = catalog
        self.s = settings or get_settings()
        self.evidence = EvidenceStore(self.s.evidence_dir)

    async def evaluate(self, req: GateRequest, policy: GatePolicy | None = None,
                       on_event: OnEvent | None = None) -> Verdict:
        policy = policy or load_policy()
        branch, table = req.branch, None

        # 1. Freeze — the first runner action (§6.5). CAS open->frozen, then revoke lease.
        if not await self.fabric.cas_gatestate(branch, GateState.OPEN, GateState.FROZEN):
            raise FreezeFailed(f"could not freeze {branch}: gate state not OPEN")
        await self.fabric.revoke_lease(branch)
        await self.fabric.cas_gatestate(branch, GateState.FROZEN, GateState.EVALUATING)

        # 2. Verify the evaluated head is unchanged (post-freeze, no more writes possible).
        current_head = self.catalog.ref_head(branch)
        head_matches = current_head == req.head_hash
        emit(on_event, StepEvent(
            kind=StepKind.FREEZE, title="Freeze branch (revoke lease)",
            status=Status.OK if head_matches else Status.FAIL,
            detail="branch frozen; evaluation begins",
            data={"transitions": ["open", "frozen", "evaluating"], "lease_state": "revoked",
                  "head": req.head_hash, "head_matches": head_matches}))

        # 3. Diff-derived signals and risk score (P6). Everything comes from the artifact.
        touched = self.catalog.diff_tables_touched("main", branch)
        table = touched[0] if touched else _infer_table(req)
        contract = load_contract(table.split(".")[-1])

        branch_arrow = self.catalog.scan_arrow(branch, table)
        main_arrow = self.catalog.scan_arrow("main", table)
        row_delta = branch_arrow.num_rows - main_arrow.num_rows
        schema_changed = _schema_signature(branch_arrow) != _schema_signature(main_arrow)
        pii_touched = bool(contract.pii_columns())

        risk = compute_risk(
            policy,
            tables_touched=len(touched) or 1,
            row_delta=row_delta,
            schema_changed=schema_changed,
            sensitivity_pii_touched=pii_touched,
        )
        emit(on_event, StepEvent(
            kind=StepKind.RISK, title="Compute risk score (from the diff)",
            detail=f"score {risk.score}",
            data={"tables_touched": risk.tables_touched, "row_delta": risk.row_delta,
                  "schema_changed": risk.schema_changed, "pii": risk.sensitivity_pii_touched,
                  "score": risk.score, "required_tiers": risk.required_tiers}))

        # 4. Run the required tiers to depth (§7).
        results: list[TierResult] = []
        _tiers = [
            ("tier0_structural", lambda: run_tier0(branch_arrow, contract), "Tier 0 — structural"),
            ("tier1_deterministic_dq", lambda: run_tier1(branch_arrow, contract), "Tier 1 — deterministic DQ"),
            ("tier2_statistical",
             lambda: run_tier2(branch_arrow, main_arrow, contract, policy.tier2_thresholds),
             "Tier 2 — statistical"),
        ]
        for key, fn, title in _tiers:
            if key not in risk.required_tiers:
                continue
            res = fn()
            results.append(res)
            emit(on_event, StepEvent(
                kind=StepKind.TIER, title=title,
                status=Status.OK if res.passed else Status.FAIL, detail=res.detail,
                data={"checks": res.checks, "offending": res.offending}))

        all_pass = head_matches and all(r.passed for r in results)
        decision = Decision.PASS if all_pass else Decision.FAIL

        # 5. Evidence bundle (content-addressed) and signed verdict.
        evidence_hash = self.evidence.put(
            {
                "task_id": req.task_id,
                "branch": branch,
                "evaluated_head": req.head_hash,
                "head_matches": head_matches,
                "rule_version": policy.rule_version,
                "risk": risk.model_dump(),
                "tier_results": [r.model_dump() for r in results],
            }
        )
        verdict = Verdict(
            task_id=req.task_id,
            branch=branch,
            head_hash=req.head_hash,
            decision=decision,
            rule_version=policy.rule_version,
            risk=risk,
            tier_results=results,
            evidence_hash=evidence_hash,
        )
        verdict.runner_signature = signing.sign(self.s.keys_dir, "runner", verdict.signing_bytes())
        await self.fabric.publish(SUBJ_GATE_VERDICTS, verdict)
        emit(on_event, StepEvent(
            kind=StepKind.VERDICT, title="Sign verdict",
            status=Status.OK if decision is Decision.PASS else Status.FAIL,
            detail=decision.value,
            data={"decision": decision.value, "rule_version": policy.rule_version,
                  "evidence_hash": evidence_hash,
                  "sig_valid": signing.verify(self.s.keys_dir, "runner",
                                              verdict.signing_bytes(), verdict.runner_signature)}))
        return verdict


def _schema_signature(table) -> tuple:
    return tuple((f.name, str(f.type)) for f in table.schema)


def _infer_table(req: GateRequest) -> str:
    # Fallback when the diff is empty (no content change); default to the demo table.
    return "sales.customers"
