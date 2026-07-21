"""End-to-end task driver: dispatch → provision → work → gate → promote.

Ties the planes together over the fabric, following the primary flow (§6). All state and
telemetry route through the catalog (data truth) and the fabric (process truth). Used by
the demo and tests.
"""

from __future__ import annotations

from dataclasses import dataclass

from .catalog import Catalog
from .contract import load_contract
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
    ) -> TaskRun:
        policy = policy or load_policy()
        contract = load_contract(table.split(".")[-1])
        main_before = self.catalog.row_count("main", table)

        # 1. Orchestrator dispatches a signed task spec (§6.1).
        fork = self.catalog.ref_head("main")
        spec = self.orch.build_task(instruction, table, fork, policy.rule_version)
        await self.orch.dispatch(spec)

        # 2. Provisioner creates the branch, lease, and vended credential (§6.2).
        branch, cred = await self.prov.provision(spec)
        ctx = WorkerContext(self.catalog, self.fabric, cred, branch, table, contract)

        # 3. Worker performs the task inside the branch (§6.3).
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

        # 4. Terminal gate request (§6.4).
        req = GateRequest(task_id=spec.task_id, branch=branch, head_hash=head)
        await self.fabric.publish(SUBJ_GATE_REQUESTS, req)

        # 5. Runner freezes, risk-scores, runs tiers, signs the verdict (§6.5–6.6).
        verdict = await self.runner.evaluate(req, policy)

        # 6. Promoter merges on verified PASS, or rejects (§6.7).
        outcome = await self.promoter.handle(verdict)

        # 7. Surveyor reconciles claims vs. catalog truth (§6.8).
        divergence = await self.surveyor.reconcile(branch, table, main_before)

        return TaskRun(
            task_id=spec.task_id,
            branch=branch,
            table=table,
            main_before=main_before,
            main_after=self.catalog.row_count("main", table),
            branch_rows=branch_rows,
            verdict=verdict,
            outcome=outcome,
            divergence=divergence,
            worker_mode=worker_mode,
        )
