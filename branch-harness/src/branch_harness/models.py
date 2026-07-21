"""Typed messages and state objects.

Per P1, messages carry *references* into catalog truth (branch, commit hash), never
authoritative table state. These models are the payloads on the JetStream subjects (§4.1)
and the values in the KV buckets (§4.3).
"""

from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


def new_task_id() -> str:
    return uuid.uuid4().hex[:12]


def now() -> float:
    return time.time()


# --- Task dispatch (tasks.dispatch.{domain}) -------------------------------------------


class TaskSpec(BaseModel):
    """Signed task assignment. `write_allowlist` encodes the write-partition map (P8)."""

    task_id: str = Field(default_factory=new_task_id)
    domain: str = "sales"
    instruction: str
    table: str                      # fully-qualified, e.g. "sales.customers"
    write_allowlist: list[str]      # tables this task may write
    fork_commit: str                # main@{pinned-commit} the branch forks from
    eval_spec_version: str          # gate rule version expected
    # The orchestrator signs the spec; agents cannot self-assign scope (TB1).
    signature: str | None = None

    def signing_bytes(self) -> bytes:
        payload = self.model_dump(exclude={"signature"})
        return _canonical(payload)


# --- Vended, branch-scoped credential (the "cell wall", P3 / TB2) ----------------------


class VendedCredential(BaseModel):
    """A short-TTL capability scoped to one branch. Modeled locally as a checked token;
    the worker's tools refuse to act unless this validates against the KV lease."""

    branch: str
    agent_id: str
    issued_at: float = Field(default_factory=now)
    ttl_seconds: float = 300.0
    # capability: read set (pinned) + write namespace (branch)
    write_tables: list[str] = Field(default_factory=list)
    read_ref: str = "main"

    def expired(self, at: float | None = None) -> bool:
        return (at or now()) > self.issued_at + self.ttl_seconds


# --- Lease + gate state (KV buckets) ---------------------------------------------------


class LeaseState(str, Enum):
    ACTIVE = "active"
    REVOKED = "revoked"
    EXPIRED = "expired"


class Lease(BaseModel):
    branch: str
    agent_id: str
    state: LeaseState = LeaseState.ACTIVE
    expires_at: float
    fork_commit: str


class GateState(str, Enum):
    OPEN = "open"
    FROZEN = "frozen"
    EVALUATING = "evaluating"
    PROMOTED = "promoted"
    REJECTED = "rejected"


# --- Branch commit events (branches.{branch}.events) -----------------------------------


class CommitEvent(BaseModel):
    branch: str
    commit_hash: str
    tables_touched: list[str]
    row_delta: int
    # Agent-claimed only; the surveyor reconciles claims against catalog truth (§3.8).
    claimed_by: str = "worker"


# --- Gate request / verdict (gate.requests / gate.verdicts) ----------------------------


class GateRequest(BaseModel):
    task_id: str
    branch: str
    head_hash: str


class RiskScore(BaseModel):
    score: float
    tables_touched: int
    row_delta: int
    schema_changed: bool
    sensitivity_pii_touched: bool
    required_tiers: list[str]


class TierResult(BaseModel):
    tier: str
    passed: bool
    checks: list[dict[str, Any]] = Field(default_factory=list)
    detail: str = ""
    offending: list[dict[str, Any]] = Field(default_factory=list)  # sample rows that failed


class Decision(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"


class Verdict(BaseModel):
    task_id: str
    branch: str
    head_hash: str                  # the evaluated head; promoter pins the merge to this
    decision: Decision
    rule_version: str               # every verdict records the rule version that judged it (P7)
    risk: RiskScore
    tier_results: list[TierResult]
    evidence_hash: str              # content-addressed evidence bundle (§4.4)
    runner_signature: str | None = None
    created_at: float = Field(default_factory=now)

    def signing_bytes(self) -> bytes:
        payload = self.model_dump(exclude={"runner_signature"}, mode="json")
        return _canonical(payload)


# --- Audit / divergence ----------------------------------------------------------------


class PromotionEvent(BaseModel):
    task_id: str
    branch: str
    action: str                     # "promoted" | "rejected" | "conflict"
    merged_hash: str | None = None
    detail: str = ""
    at: float = Field(default_factory=now)


class DivergenceAlarm(BaseModel):
    branch: str
    kind: str                       # e.g. "row_delta_mismatch", "phantom_commit"
    claimed: dict[str, Any]
    observed: dict[str, Any]
    detail: str = ""
    at: float = Field(default_factory=now)


def _canonical(payload: dict[str, Any]) -> bytes:
    """Deterministic bytes for signing (sorted keys, compact separators)."""
    import json

    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
