"""NATS JetStream fabric: streams, KV buckets, and publish/consume helpers.

The fabric is the sole source of truth for intent and lifecycle (P2): task assignment,
leases, gate state, and the audit trail live here — not in the catalog. Subjects and
streams follow §4; KV buckets follow §4.3 with CAS-enforced transitions.
"""

from __future__ import annotations

from typing import AsyncIterator

import nats
from nats.js import JetStreamContext
from nats.js.api import KeyValueConfig, RetentionPolicy, StreamConfig
from nats.js.errors import BucketNotFoundError
from pydantic import BaseModel

from .config import Settings, get_settings
from .models import GateState, Lease, LeaseState, now

# --- subjects (§4.1) -------------------------------------------------------------------

SUBJ_TASKS = "tasks.dispatch"            # tasks.dispatch.{domain}
SUBJ_BRANCH_EVENTS = "branches"          # branches.{branch}.events
SUBJ_GATE_REQUESTS = "gate.requests"
SUBJ_GATE_VERDICTS = "gate.verdicts"
SUBJ_AUDIT = "audit"                     # audit.>  (mirror of everything)

KV_LEASES = "leases"
KV_GATESTATE = "gatestate"


def branch_events_subject(branch: str) -> str:
    return f"{SUBJ_BRANCH_EVENTS}.{branch}.events"


class Fabric:
    def __init__(self, settings: Settings | None = None) -> None:
        self.s = settings or get_settings()
        self.nc: nats.NATS | None = None
        self.js: JetStreamContext | None = None

    async def connect(self) -> "Fabric":
        self.nc = await nats.connect(self.s.nats_url)
        self.js = self.nc.jetstream()
        return self

    async def close(self) -> None:
        if self.nc is not None:
            await self.nc.drain()

    # --- topology (§4.2 / §4.3) --------------------------------------------------------

    async def ensure_topology(self) -> None:
        assert self.js is not None
        streams = [
            StreamConfig(name="TASKS", subjects=["tasks.dispatch.>"],
                         retention=RetentionPolicy.WORK_QUEUE),
            # Spec calls for Interest retention (short horizon), but the surveyor
            # reconciles *after* the worker commits, so it needs the events retained
            # rather than dropped for lack of a bound consumer. Use Limits with a short
            # max_age to approximate the short horizon.
            StreamConfig(name="BRANCH_EVENTS", subjects=["branches.>"],
                         retention=RetentionPolicy.LIMITS, max_age=3600),  # seconds
            StreamConfig(name="GATE", subjects=["gate.>"],
                         retention=RetentionPolicy.LIMITS),
            StreamConfig(name="AUDIT", subjects=["audit.>"],
                         retention=RetentionPolicy.LIMITS),
        ]
        for cfg in streams:
            try:
                await self.js.add_stream(cfg)
            except Exception:
                try:
                    await self.js.update_stream(cfg)
                except Exception:
                    # Some fields (e.g. retention) can't be updated in place — recreate.
                    try:
                        await self.js.delete_stream(cfg.name)
                    except Exception:
                        pass
                    await self.js.add_stream(cfg)
        for bucket in (KV_LEASES, KV_GATESTATE):
            try:
                await self.js.key_value(bucket)
            except BucketNotFoundError:
                await self.js.create_key_value(KeyValueConfig(bucket=bucket, history=10))

    # --- publish (mirrors every message to audit.> ) ----------------------------------

    async def publish(self, subject: str, payload: BaseModel, *, mirror_audit: bool = True) -> None:
        assert self.js is not None
        data = payload.model_dump_json().encode()
        await self.js.publish(subject, data)
        if mirror_audit and not subject.startswith(f"{SUBJ_AUDIT}."):
            await self.js.publish(f"{SUBJ_AUDIT}.{subject}", data)

    async def subscribe(self, subject: str, durable: str) -> AsyncIterator[tuple[bytes, object]]:
        """Yield (data, msg) for a durable pull-ish subscription. Caller acks via msg.ack()."""
        assert self.js is not None
        sub = await self.js.subscribe(subject, durable=durable)
        async for msg in sub.messages:
            yield msg.data, msg

    async def drain_subject(self, subject: str, *, max_msgs: int = 500, timeout: float = 0.5) -> list[bytes]:
        """Read all currently-available messages on a subject via an ephemeral pull
        consumer (no ack side effects on durables). Used by the observability plane to
        reconstruct history from the streams."""
        assert self.js is not None
        psub = await self.js.pull_subscribe(subject, durable=None)
        out: list[bytes] = []
        while len(out) < max_msgs:
            try:
                msgs = await psub.fetch(min(50, max_msgs - len(out)), timeout=timeout)
            except Exception:
                break
            if not msgs:
                break
            for m in msgs:
                out.append(m.data)
                await m.ack()
        await psub.unsubscribe()
        return out

    async def kv_keys(self, bucket: str) -> list[str]:
        assert self.js is not None
        kv = await self.js.key_value(bucket)
        try:
            return await kv.keys()
        except Exception:
            return []

    # --- KV: leases (§4.3) -------------------------------------------------------------

    async def write_lease(self, lease: Lease) -> int:
        assert self.js is not None
        kv = await self.js.key_value(KV_LEASES)
        return await kv.put(lease.branch, lease.model_dump_json().encode())

    async def get_lease(self, branch: str) -> Lease | None:
        assert self.js is not None
        kv = await self.js.key_value(KV_LEASES)
        try:
            entry = await kv.get(branch)
        except Exception:
            return None
        if entry.value is None:
            return None
        return Lease.model_validate_json(entry.value)

    async def revoke_lease(self, branch: str) -> None:
        """Freeze step (§6.5): revoke the agent's write lease. Idempotent."""
        assert self.js is not None
        kv = await self.js.key_value(KV_LEASES)
        lease = await self.get_lease(branch)
        if lease is None:
            return
        lease.state = LeaseState.REVOKED
        await kv.put(branch, lease.model_dump_json().encode())

    def lease_valid(self, lease: Lease | None) -> bool:
        return lease is not None and lease.state == LeaseState.ACTIVE and now() < lease.expires_at

    # --- KV: gate state machine (CAS-enforced, §4.3) ----------------------------------

    async def init_gatestate(self, branch: str) -> None:
        assert self.js is not None
        kv = await self.js.key_value(KV_GATESTATE)
        await kv.put(branch, GateState.OPEN.value.encode())

    async def get_gatestate(self, branch: str) -> tuple[GateState, int]:
        assert self.js is not None
        kv = await self.js.key_value(KV_GATESTATE)
        entry = await kv.get(branch)
        return GateState(entry.value.decode()), entry.revision

    async def cas_gatestate(self, branch: str, expect: GateState, new: GateState) -> bool:
        """Compare-and-swap a gate-state transition. Returns False if the current state
        is not `expect` (someone else transitioned first)."""
        assert self.js is not None
        kv = await self.js.key_value(KV_GATESTATE)
        entry = await kv.get(branch)
        if GateState(entry.value.decode()) != expect:
            return False
        try:
            await kv.update(branch, new.value.encode(), last=entry.revision)
            return True
        except Exception:
            return False

    async def set_gatestate(self, branch: str, new: GateState) -> None:
        assert self.js is not None
        kv = await self.js.key_value(KV_GATESTATE)
        await kv.put(branch, new.value.encode())
