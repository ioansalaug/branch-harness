"""Branch provisioner (§3.2) — trusted, minimal-surface control-plane service.

On dispatch: verifies the signed task spec, creates ``agent/{task-id}`` from the pinned
fork commit, writes the KV lease with a TTL, initializes the gate state, and issues the
branch-scoped vended credential. Cannot merge; cannot read data.
"""

from __future__ import annotations

from . import signing
from .catalog import Catalog
from .config import Settings, get_settings
from .fabric import Fabric
from .models import Lease, LeaseState, TaskSpec, VendedCredential, now


class BadTaskSignature(RuntimeError):
    pass


class Provisioner:
    def __init__(self, fabric: Fabric, catalog: Catalog, settings: Settings | None = None) -> None:
        self.fabric = fabric
        self.catalog = catalog
        self.s = settings or get_settings()

    async def provision(self, spec: TaskSpec, lease_ttl_seconds: float = 300.0) -> tuple[str, VendedCredential]:
        # TB1: reject specs not signed by the orchestrator.
        if not spec.signature or not signing.verify(
            self.s.keys_dir, "orchestrator", spec.signing_bytes(), spec.signature
        ):
            raise BadTaskSignature("task spec signature invalid or missing")

        branch = f"agent/{spec.task_id}"
        fork = self.catalog.create_branch(branch, from_ref="main", from_hash=spec.fork_commit)

        expires_at = now() + lease_ttl_seconds
        await self.fabric.write_lease(
            Lease(branch=branch, agent_id=f"agent-{spec.task_id}", state=LeaseState.ACTIVE,
                  expires_at=expires_at, fork_commit=fork)
        )
        await self.fabric.init_gatestate(branch)

        cred = VendedCredential(
            branch=branch,
            agent_id=f"agent-{spec.task_id}",
            ttl_seconds=lease_ttl_seconds,
            write_tables=spec.write_allowlist,
            read_ref="main",
        )
        return branch, cred
