# Branch-Sandboxed Agents with Evaluator-Gated Promotion

[![GitHub repo](https://img.shields.io/badge/GitHub-ioansalaug%2Fbranch--harness-181717?logo=github)](https://github.com/ioansalaug/branch-harness)

A reference architecture — and a **faithful-but-local** implementation of it — in which AI
agents perform data work inside catalog-level **branches** of a lakehouse, with promotion
to the production branch controlled exclusively by a versioned, tiered evaluation harness.
Containment is cryptographic (branch-scoped vended credentials), not behavioral; the
evaluator inspects materialized artifacts, never agent narratives; and a separate promoter
is the sole principal allowed to merge.

## Repository layout

| Path | What it is |
|---|---|
| [`agent-branch-harness-reference-architecture.md`](agent-branch-harness-reference-architecture.md) | The reference architecture spec (v0.3): principles, components, trust boundaries, flows. |
| [`branch-harness/`](branch-harness/) | The working local implementation (Python). See its [README](branch-harness/README.md) for the quickstart. |
| [`docs/implementation-plan.md`](docs/implementation-plan.md) | The build plan, reconciled with the as-built stack. |

## The local implementation, in one paragraph

`branch-harness/` runs the whole loop locally on macOS: **Nessie + Apache Iceberg** (Docker)
with a **MinIO/S3** warehouse for real catalog branch/merge with compare-and-swap;
**NATS JetStream** as the coordination fabric (streams + KV); a **Claude Agent SDK** worker
boxed into only branch-scoped tools (OAuth-token auth); and **PyIceberg + DuckDB** as the
evaluation engine. A signed task is dispatched → an `agent/{id}` branch is provisioned with a
short-TTL lease → the worker writes rows through vended, capability-checked tools → the
runner freezes the branch, risk-scores the diff, runs evaluation tiers 0–2, and signs a
verdict → the promoter verifies the signature and CAS-merges to `main` (or rejects).

```bash
cd branch-harness
uv sync
nats-server -js &
docker compose up -d
uv run branch-harness bootstrap
uv run branch-harness demo            # full end-to-end demo
uv run branch-harness watch clean     # watch one run execute live
```

Full setup, the `watch` live visualizer, and the scenario walkthrough are in
[`branch-harness/README.md`](branch-harness/README.md).
