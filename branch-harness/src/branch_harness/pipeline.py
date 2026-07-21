"""End-to-end task driver: dispatch → provision → work → gate → promote.

Ties the planes together over the fabric, following the primary flow (§6). All state and
telemetry route through the catalog (data truth) and the fabric (process truth). Used by
the demo and tests.
"""

from __future__ import annotations

from dataclasses import dataclass

from .catalog import Catalog
from .contract import load_contract
from .events import OnEvent, Phase, Status, StepEvent, StepKind, emit
from .fabric import SUBJ_GATE_REQUESTS, Fabric
from .models import GateRequest, Verdict
from .orchestrator import Orchestrator
from .policy import GatePolicy, load_policy
from .promoter import Promoter, PromotionOutcome
from .provisioner import Provisioner
from .runner import Runner
from .surveyor import Surveyor
from .worker import WorkerContext, run_llm, run_scripted, run_scripted_gaming


@dataclass
class TaskRun:
    task_id: str
    branch: str
    table: str
    main_before: int
    main_after: int
    branch_rows: int
    verdict: Verdict
    outcome: PromotionOutcome
    divergence: object | None
    worker_mode: str


class Pipeline:
    def __init__(self, fabric: Fabric, catalog: Catalog, settings=None) -> None:
        self.fabric = fabric
        self.catalog = catalog
        self.orch = Orchestrator(fabric, settings)
        self.prov = Provisioner(fabric, catalog, settings)
        self.runner = Runner(fabric, catalog, settings)
        self.promoter = Promoter(fabric, catalog, settings)
        self.surveyor = Surveyor(fabric, catalog)
        self.s = settings

    async def run_task(
        self,
        instruction: str,
        table: str = "sales.customers",
        *,
        rows: list[dict] | None = None,
        use_llm: bool = False,
        gaming_inflate: int = 0,
        policy: GatePolicy | None = None,
        on_event: OnEvent | None = None,
    ) -> TaskRun:
        policy = policy or load_policy()
        contract = load_contract(table.split(".")[-1])
        main_before = self.catalog.row_count("main", table)

        # 1. Orchestrator dispatches a signed task spec (§6.1).
        fork = self.catalog.ref_head("main")
        spec = self.orch.build_task(instruction, table, fork, policy.rule_version)
        await self.orch.dispatch(spec)
        emit(on_event, StepEvent(
            kind=StepKind.DISPATCH, title="Dispatch signed task spec",
            detail=f"tasks.dispatch.{spec.domain}",
            data={"task_id": spec.task_id, "domain": spec.domain,
                  "write_allowlist": spec.write_allowlist, "fork_commit": fork}))

        # 2. Provisioner creates the branch, lease, and vended credential (§6.2).
        branch, cred = await self.prov.provision(spec)
        emit(on_event, StepEvent(
            kind=StepKind.BRANCH, title="Provision branch + lease + vended credential",
            detail=branch, data={"branch": branch, "fork_commit": fork}))
        ctx = WorkerContext(self.catalog, self.fabric, cred, branch, table, contract)

        # 3. Worker performs the task inside the branch (§6.3).
        emit(on_event, StepEvent(
            kind=StepKind.WORK, phase=Phase.START, title="Worker writes rows in the branch",
            status=Status.RUNNING,
            detail="agent is working…" if use_llm else "writing rows…"))
        if use_llm:
            from .config import get_settings
            s = get_settings()
            await run_llm(ctx, instruction, s.worker_model, s.worker_env())
            worker_mode = "llm"
        elif gaming_inflate:
            await run_scripted_gaming(ctx, rows or [], gaming_inflate)
            worker_mode = "scripted-gaming"
        else:
            await run_scripted(ctx, rows or [])
            worker_mode = "scripted"

        head = self.catalog.ref_head(branch)
        branch_rows = self.catalog.row_count(branch, table)
        appended = self.catalog.appended_rows(branch, table, f"main@{fork}")
        new_keys = sum(1 for r in appended if r.get("_new_key"))
        dup_keys = len(appended) - new_keys
        emit(on_event, StepEvent(
            kind=StepKind.WORK, phase=Phase.END, title="Worker writes rows in the branch",
            detail=f"{len(appended)} rows appended to {branch}",
            data={"appended_rows": appended, "appended": len(appended),
                  "new_keys": new_keys, "dup_keys": dup_keys, "worker_mode": worker_mode}))

        # 4. Terminal gate request (§6.4).
        req = GateRequest(task_id=spec.task_id, branch=branch, head_hash=head)
        await self.fabric.publish(SUBJ_GATE_REQUESTS, req)

        # 5. Runner freezes, risk-scores, runs tiers, signs the verdict (§6.5–6.6).
        verdict = await self.runner.evaluate(req, policy, on_event=on_event)

        # 6. Promoter merges on verified PASS, or rejects (§6.7).
        outcome = await self.promoter.handle(verdict)
        main_after = self.catalog.row_count("main", table)
        _pstatus = {"promoted": Status.OK, "rejected": Status.FAIL, "conflict": Status.WARN}
        emit(on_event, StepEvent(
            kind=StepKind.PROMOTE, title="Promoter merges (or rejects)",
            status=_pstatus.get(outcome.action, Status.WARN), detail=outcome.detail,
            data={"action": outcome.action, "merged_hash": outcome.merged_hash,
                  "main_before": main_before, "main_after": main_after}))

        # 7. Surveyor reconciles claims vs. catalog truth (§6.8).
        divergence = await self.surveyor.reconcile(branch, table, main_before)
        emit(on_event, StepEvent(
            kind=StepKind.SURVEY, title="Surveyor reconciles claims vs. catalog",
            status=Status.WARN if divergence is not None else Status.OK,
            detail=(divergence.detail if divergence is not None else "claims match catalog"),
            data=({"divergence": True, "claimed": divergence.claimed,
                   "observed": divergence.observed} if divergence is not None
                  else {"divergence": False})))

        return TaskRun(
            task_id=spec.task_id,
            branch=branch,
            table=table,
            main_before=main_before,
            main_after=main_after,
            branch_rows=branch_rows,
            verdict=verdict,
            outcome=outcome,
            divergence=divergence,
            worker_mode=worker_mode,
        )
