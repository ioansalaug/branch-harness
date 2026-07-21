"""Orchestrator (§3.1) — control plane, trusted for planning only.

Decomposes work into signed task specs and maintains the data-ownership map (table →
write-allowlist) that guarantees write-partitioning (P8). Holds no data-plane write
capability. Signs specs so agents cannot self-assign scope (TB1).
"""

from __future__ import annotations

from . import signing
from .config import Settings, get_settings
from .fabric import SUBJ_TASKS, Fabric
from .models import TaskSpec


class Orchestrator:
    def __init__(self, fabric: Fabric, settings: Settings | None = None) -> None:
        self.fabric = fabric
        self.s = settings or get_settings()
        # Data-ownership map: which task/domain may write which tables (P8). For the demo
        # one writer per table; a real orchestrator would partition across concurrent tasks.
        self.write_partition: dict[str, list[str]] = {"sales.customers": ["sales.customers"]}

    def build_task(self, instruction: str, table: str, fork_commit: str,
                   rule_version: str, domain: str = "sales") -> TaskSpec:
        allowlist = self.write_partition.get(table, [table])
        spec = TaskSpec(
            domain=domain,
            instruction=instruction,
            table=table,
            write_allowlist=allowlist,
            fork_commit=fork_commit,
            eval_spec_version=rule_version,
        )
        spec.signature = signing.sign(self.s.keys_dir, "orchestrator", spec.signing_bytes())
        return spec

    async def dispatch(self, spec: TaskSpec) -> None:
        await self.fabric.publish(f"{SUBJ_TASKS}.{spec.domain}", spec)
