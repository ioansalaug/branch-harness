"""Janitor (§3.9) — observability plane.

Lease-expiry consumer: discards abandoned branches whose lease has expired without ever
reaching a terminal gate state. Mitigates the storage-cost DoS of branches that pin files
(a lease TTL + janitor, per the threat model).
"""

from __future__ import annotations

from dataclasses import dataclass

from .catalog import Catalog
from .fabric import KV_LEASES, Fabric
from .models import GateState, LeaseState, now


@dataclass
class Swept:
    branch: str
    reason: str


class Janitor:
    def __init__(self, fabric: Fabric, catalog: Catalog) -> None:
        self.fabric = fabric
        self.catalog = catalog

    async def sweep(self, at: float | None = None) -> list[Swept]:
        at = at or now()
        swept: list[Swept] = []
        for branch in await self.fabric.kv_keys(KV_LEASES):
            lease = await self.fabric.get_lease(branch)
            if lease is None:
                continue
            # Only abandoned branches: lease past TTL, never revoked/terminal, and the gate
            # never advanced past OPEN (an evaluated branch is retained per retention policy).
            expired = at > lease.expires_at and lease.state == LeaseState.ACTIVE
            try:
                gs, _ = await self.fabric.get_gatestate(branch)
            except Exception:
                gs = GateState.OPEN
            if expired and gs == GateState.OPEN:
                try:
                    self.catalog.delete_branch(branch)
                except Exception:
                    pass
                lease.state = LeaseState.EXPIRED
                await self.fabric.write_lease(lease)
                swept.append(Swept(branch=branch, reason="lease expired, branch abandoned"))
        return swept
