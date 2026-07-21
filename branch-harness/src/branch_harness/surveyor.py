"""Surveyor (§3.8) — observability plane.

Reconciles agent-claimed events against catalog commit truth and emits divergence
telemetry. Divergence between narrative and artifact is a first-class alarm: it means the
agent malfunctioned or is gaming the gate. The surveyor reads claimed CommitEvents from the
BRANCH_EVENTS stream and compares their aggregate row delta to what the catalog actually
holds (P4: artifacts are authoritative; claims are not).
"""

from __future__ import annotations

from .catalog import Catalog
from .fabric import SUBJ_AUDIT, Fabric, branch_events_subject
from .models import CommitEvent, DivergenceAlarm


class Surveyor:
    def __init__(self, fabric: Fabric, catalog: Catalog) -> None:
        self.fabric = fabric
        self.catalog = catalog

    async def reconcile(self, branch: str, table: str, baseline_rows: int) -> DivergenceAlarm | None:
        # Claimed: aggregate row_delta across the branch's commit events.
        raw = await self.fabric.drain_subject(branch_events_subject(branch))
        claimed = 0
        for data in raw:
            ev = CommitEvent.model_validate_json(data)
            claimed += ev.row_delta

        # Observed: the catalog is the source of truth.
        observed = self.catalog.row_count(branch, table) - baseline_rows

        if claimed != observed:
            alarm = DivergenceAlarm(
                branch=branch,
                kind="row_delta_mismatch",
                claimed={"row_delta": claimed},
                observed={"row_delta": observed},
                detail=f"agent claimed {claimed} rows added; catalog shows {observed}",
            )
            await self.fabric.publish(f"{SUBJ_AUDIT}.divergence.{branch}", alarm, mirror_audit=False)
            return alarm
        return None
