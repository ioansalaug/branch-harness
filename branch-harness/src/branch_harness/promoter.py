"""Promoter (§3.6) — the only principal with merge rights on `main`.

Acts solely on verified runner signatures (P5). On a signed PASS: merge with a CAS
precondition on the current main head, pinning the evaluated branch head (TB3/TB4). On
FAIL: mark the branch rejected (retained for forensics). A forged or unsigned verdict is
refused. A merge conflict is a coordination escalation, not a routine event (P8).
"""

from __future__ import annotations

from dataclasses import dataclass

from . import signing
from .catalog import Catalog, MergeConflict
from .config import Settings, get_settings
from .fabric import SUBJ_AUDIT, Fabric
from .models import Decision, GateState, PromotionEvent, Verdict


class ForgedVerdict(RuntimeError):
    pass


@dataclass
class PromotionOutcome:
    action: str                       # "promoted" | "rejected" | "conflict"
    merged_hash: str | None = None
    detail: str = ""


class Promoter:
    def __init__(self, fabric: Fabric, catalog: Catalog, settings: Settings | None = None) -> None:
        self.fabric = fabric
        self.catalog = catalog
        self.s = settings or get_settings()

    async def handle(self, verdict: Verdict) -> PromotionOutcome:
        # Verify the runner signature before doing anything (P5).
        if not verdict.runner_signature or not signing.verify(
            self.s.keys_dir, "runner", verdict.signing_bytes(), verdict.runner_signature
        ):
            raise ForgedVerdict(f"verdict for {verdict.branch} failed signature verification")

        if verdict.decision is Decision.FAIL:
            await self.fabric.set_gatestate(verdict.branch, GateState.REJECTED)
            outcome = PromotionOutcome(action="rejected", detail="verdict FAIL; branch retained")
        else:
            # PASS: CAS merge into main, pinning the evaluated branch head (TOCTOU closure).
            expected_main = self.catalog.ref_head("main")
            try:
                result = self.catalog.merge_to_main(verdict.branch, verdict.head_hash, expected_main)
                if result.applied:
                    await self.fabric.set_gatestate(verdict.branch, GateState.PROMOTED)
                    outcome = PromotionOutcome(action="promoted", merged_hash=result.resultant_hash,
                                               detail="merged to main")
                else:
                    outcome = PromotionOutcome(action="conflict", detail="merge not applied")
            except MergeConflict as e:
                # A conflict is a coordination escalation, not a rejected verdict (P8).
                outcome = PromotionOutcome(action="conflict", detail=str(e))

        await self.fabric.publish(
            f"{SUBJ_AUDIT}.promotion.{verdict.branch}",
            PromotionEvent(task_id=verdict.task_id, branch=verdict.branch, action=outcome.action,
                           merged_hash=outcome.merged_hash, detail=outcome.detail),
            mirror_audit=False,
        )
        return outcome
