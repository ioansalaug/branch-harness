# branch-harness

[![GitHub repo](https://img.shields.io/badge/GitHub-ioansalaug%2Fbranch--harness-181717?logo=github)](https://github.com/ioansalaug/branch-harness)

A **faithful-but-local** sample app for the *Branch-Sandboxed Agents with Evaluator-Gated
Promotion* reference architecture. AI agents do data work inside catalog-level **branches**
of a local Iceberg lakehouse, and promotion to `main` is gated exclusively by a versioned,
tiered evaluation harness.

- **Containment (P3)** — the worker agent holds no storage credentials; every write flows
  through a short-TTL, branch-scoped vended capability. Locally this is enforced by giving
  the Claude Agent SDK worker *only* branch-scoped MCP tools (no filesystem/bash), and each
  tool refuses to act unless the KV lease is ACTIVE (not frozen) and the table is in the
  vended write set.
- **Evaluator-gated merge (P5)** — a read-only runner inspects materialized branch state,
  computes a risk score from the diff, runs tiers 0–2, and signs a verdict (ed25519). A
  separate promoter is the only principal that merges to `main`, verifying the signature
  first and merging with a CAS precondition on the evaluated head (TOCTOU closure).

## Stack (all local, macOS)

| Concern | Implementation |
|---|---|
| Catalog / branches | Nessie (Docker via OrbStack), Iceberg REST, CAS branch/merge |
| Warehouse storage | **MinIO (S3)** — Nessie's catalog requires an object store (not `file://`); S3 is also the more faithful substrate for the vended-credential "cell wall" |
| Coordination fabric | NATS JetStream (`nats-server -js`) — streams + KV with revision CAS |
| Worker | Claude Agent SDK (`claude-agent-sdk`), **OAuth-token auth** |
| Evaluation engine | PyIceberg + DuckDB |
| Live visualization | `rich` — real-time per-run trace (`watch` command) |

## Prerequisites

- OrbStack (or any Docker), `nats-server` (`brew install nats-server`), `uv`, a JDK is not
  needed (Nessie runs in Docker).
- Claude Pro/Max for the OAuth worker token (only required for `demo --llm`).

## Quickstart

```bash
uv sync                            # runtime deps
cp .env.example .env               # all keys are BH_-prefixed (won't collide with ambient env)

# Worker auth (only needed for `demo --llm`): OAuth token, NOT an API key.
claude setup-token                 # then put the token in .env as BH_CLAUDE_CODE_OAUTH_TOKEN
# leave ANTHROPIC_API_KEY unset so it can't shadow the OAuth token

nats-server -js &                  # native JetStream
docker compose up -d               # MinIO + bucket + Nessie on :19120

uv run branch-harness bootstrap    # create streams/KV, seed main.customers (8 rows)
uv run branch-harness demo         # scripted end-to-end demo (no token needed)
uv run branch-harness demo --llm   # scenario A uses the real Claude Agent SDK worker
uv run branch-harness watch clean  # run ONE task and watch it execute live (see below)
uv run branch-harness clean        # delete any leftover agent/* branches
```

## Watching a run live

`watch` drives a single task through the harness and renders each step in real time,
showing the **exact changes**: the rows the worker wrote (branch − fork diff), the
gate-state transitions, which rows/values tripped which data-quality rule, the signed
verdict, and the merge (or reject).

```bash
uv run branch-harness watch clean            # 2 valid rows -> PASS -> merge
uv run branch-harness watch buggy            # dup id + bad country -> tier-1 FAIL (shows offending rows)
uv run branch-harness watch gaming           # writes 2, claims 5 -> surveyor divergence
uv run branch-harness watch clean --llm       # the real Claude Agent SDK worker (spinner during its turn)
uv run branch-harness watch clean --keep-branch   # don't delete the agent branch afterward
```

Each step prints as it happens (step 3 shows an "exact rows added" table; a failing tier
shows the offending rows), so you see the run unfold rather than a post-hoc summary.

## What the demo shows

| Scenario | Demonstrates |
|---|---|
| A. Clean task | dispatch → branch → write → freeze → risk-scored tiers 0–2 → **PASS** → CAS merge; prints the audit ledger chain |
| B. Buggy task | tier-1 DQ catches duplicate id + disallowed country → **FAIL** → reject, `main` untouched |
| C. Containment | a write to a **frozen** branch is denied by the cell wall (lease revoked) |
| D. Gate gaming | worker writes 2 rows but claims 5 → **surveyor** flags claim-vs-artifact divergence |
| E. Janitor | an abandoned branch (expired lease) is swept |

## Tests

```bash
uv sync --extra dev
uv run --extra dev pytest -q       # risk scoring, tiers, signing
```

## Notes / deviations from the plan

- **MinIO/S3 instead of a filesystem warehouse.** Nessie's integrated Iceberg REST catalog
  only supports object-store schemes (s3/gcs/adls); `file://` is rejected. MinIO was pulled
  from the v2 list into v1 out of necessity — and it models the credential-vending "cell
  wall" more faithfully than a shared filesystem would.
- **`s3fs`** is a client dependency because Nessie vends `py-io-impl: FsspecFileIO` in the
  table config (server overrides win over the client's `py-io-impl`).
- **`BH_` env prefix** namespaces all config so ambient env vars can't shadow `.env`.

## Deferred to v2

Real STS/scoped-token vending (currently a checked capability over MinIO); tiers 3
(policy-as-code) / 4 (LLM judge — must be a different model family than the worker, TB4) /
5 (human review); the meta-gated, forward-only amendment flow; transparency-log verdict
countersigning (D3).

See `../agent-branch-harness-reference-architecture.md` for the full spec.
