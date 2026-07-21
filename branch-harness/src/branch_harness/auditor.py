"""Auditor (§3.9) — observability plane.

Durable consumer on ``audit.>``. Builds the ledger chain for a task:
task dispatch → branch commits → gate request → verdict → promotion. The AUDIT stream is
the event-sourced system of record for *process* (not data — that's the catalog).
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from .fabric import SUBJ_AUDIT, Fabric


@dataclass
class LedgerEntry:
    order: int
    kind: str
    summary: str
    subject: str


class Auditor:
    def __init__(self, fabric: Fabric) -> None:
        self.fabric = fabric

    async def build_ledger(self, task_id: str, branch: str) -> list[LedgerEntry]:
        # audit.> messages are published as `audit.<original-subject>`; the promotion and
        # divergence subjects are published directly under audit.* by their producers.
        raw = await self.fabric.drain_subject(f"{SUBJ_AUDIT}.>")
        entries: list[LedgerEntry] = []
        for data in raw:
            try:
                payload = json.loads(data)
            except Exception:
                continue
            # Correlate by task_id or branch.
            blob = json.dumps(payload)
            if task_id not in blob and branch not in blob:
                continue
            # Reconstruct the subject class from payload shape (subject isn't on the message
            # body), so infer the stage from distinctive fields.
            stage = _infer_stage(payload)
            if stage is None:
                continue
            order, kind = stage
            entries.append(LedgerEntry(order=order, kind=kind, summary=_summarize(kind, payload),
                                       subject=kind))
        entries.sort(key=lambda e: (e.order, e.summary))
        # de-dup identical consecutive summaries
        deduped: list[LedgerEntry] = []
        for e in entries:
            if not deduped or deduped[-1].summary != e.summary:
                deduped.append(e)
        return deduped


def _infer_stage(p: dict) -> tuple[int, str] | None:
    if "instruction" in p and "write_allowlist" in p:
        return (0, "task_dispatched")
    if "commit_hash" in p and "row_delta" in p:
        return (1, "branch_commit")
    if set(p) == {"task_id", "branch", "head_hash"}:
        return (2, "gate_request")
    if "decision" in p and "tier_results" in p:
        return (3, "verdict")
    if "action" in p and "merged_hash" in p:
        return (4, "promotion")
    if "kind" in p and "claimed" in p:
        return (5, "divergence")
    return None


def _summarize(kind: str, p: dict) -> str:
    if kind == "task_dispatched":
        return f"task {p['task_id']} dispatched: {p['instruction'][:50]}"
    if kind == "branch_commit":
        return f"commit {p['commit_hash'][:12]} (+{p['row_delta']} rows, tables={p['tables_touched']})"
    if kind == "gate_request":
        return f"gate request for {p['branch']} @ {p['head_hash'][:12]}"
    if kind == "verdict":
        return (f"verdict {p['decision']} (rule {p['rule_version']}, risk {p['risk']['score']}, "
                f"evidence {p['evidence_hash'][:12]})")
    if kind == "promotion":
        h = (p.get('merged_hash') or '')[:12]
        return f"promotion: {p['action']}" + (f" -> main@{h}" if h else "")
    if kind == "divergence":
        return f"DIVERGENCE {p['kind']}: {p['detail']}"
    return kind
