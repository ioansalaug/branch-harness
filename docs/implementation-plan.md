# Plan: Local Branch-Sandboxed Agent Harness (Python, macOS)

## Context

`agent-branch-harness-reference-architecture.md` (v0.3) describes a system where AI
agents do data work inside catalog-level **branches** of a lakehouse, and promotion to
the production branch is gated exclusively by a versioned, tiered evaluation harness.
The two ideas that make it more than "an agent that writes tables" are:

- **Cryptographic containment (P3)** — the agent holds no storage credentials; every
  write flows through branch-scoped, short-TTL vended credentials ("cell wall").
- **Evaluate artifacts, never narratives (P4) + evaluator-gated merge** — a read-only
  harness inspects the *materialized* branch state, and a separate promoter is the sole
  principal allowed to merge to `main` ("lit floor's door").

This project is a **faithful-but-local** sample app on macOS. The working directory is
empty except the spec, so this is greenfield. Local toolkit is already installed:
`nats-server` (native JetStream), Docker via **OrbStack** (active context `orbstack`,
server 29.4.0; colima is installed but not running), `uv`/`python3.14`. Nessie and MinIO
run in Docker.

> **Build note (reconciled):** the plan originally specified a local-filesystem Iceberg
> warehouse. Nessie's integrated Iceberg REST catalog **rejects the `file://` scheme** — it
> only supports object stores (s3/gcs/adls). MinIO (S3) — originally listed as a v2 upgrade —
> was therefore pulled into v1. This is also the more faithful substrate for the
> vended-credential "cell wall" (P3), since storage access is S3, scoped by bucket/prefix.

**Decisions locked with the user:**
- Branch substrate: **Nessie + Apache Iceberg in Docker**, warehouse in **MinIO (S3)**,
  PyIceberg client (spec decision D1). Real catalog-level branch/merge with CAS.
- Worker: **real LLM agent via the Claude Agent SDK** (`claude-agent-sdk`), given *only*
  branch-scoped in-process MCP tools — no filesystem/bash tools. **Auth via OAuth token,
  not API key**: the SDK inherits the Claude Code credential chain, so we set
  `CLAUDE_CODE_OAUTH_TOKEN` (generated once with `claude setup-token`) and keep
  `ANTHROPIC_API_KEY` unset so it can't shadow the OAuth token.
- Scope: **Core + observability** — orchestrator, provisioner, worker, harness runner
  (tiers 0–2), promoter, auditor, **surveyor**, **janitor**. Deferred to v2: tiers 3–5
  (incl. LLM judge), the meta-gated amendment flow, and real cryptographic STS vending.

Intended outcome: `python -m branch_harness demo` runs one task end-to-end — dispatch →
branch → LLM worker writes rows through vended tools → freeze → risk-scored tiers →
signed verdict → CAS merge (or reject) — with the audit ledger and surveyor divergence
telemetry printed.

## Architecture: spec → local implementation

| Spec element | Local implementation |
|---|---|
| Catalog = source of truth for data (P1) | Nessie (Docker) fronting Iceberg REST; branches `main` + `agent/{task-id}` |
| Fabric = source of truth for intent (P2) | NATS JetStream (native `nats-server -js`); streams + KV |
| Containment is cryptographic (P3) | **Modeled**: provisioner issues a short-TTL, branch-scoped *capability* in KV `leases`; worker's MCP tools refuse writes unless the lease is valid + branch not frozen. Storage is S3 (MinIO); v1 uses static warehouse creds. (v2: scoped STS/per-branch-prefix tokens for true crypto containment — noted, not built.) |
| Evaluate artifacts not narratives (P4) | Runner reads materialized branch tables via PyIceberg/DuckDB; agent self-reports are telemetry only |
| Separation of evaluate & promote (P5) | `runner` identity is read-only + signs verdicts (ed25519); `promoter` is the only caller of Nessie merge and verifies the signature first |
| Proportionate gating (P6) | `runner` computes a risk score from the branch **diff** (tables touched, row delta, schema change, sensitivity labels); score selects tier depth |
| Forward-only amendment (P7) | Rule store = versioned `rules/gate_policy.v1.json`; every verdict stamps `rule_version`. (Amendment automation deferred.) |
| Write-partitioned topology (P8) | Orchestrator holds a static table→task write-allowlist; demo keeps one writer per table |
| Evaluation tiers (§7) | tier0 structural (schema vs data contract), tier1 deterministic DQ (uniqueness/null/refint via DuckDB SQL), tier2 statistical (distribution/volume drift vs `main`) |

## Project layout

```
branch-harness/
  pyproject.toml                 # uv-managed; deps below
  docker-compose.yml             # MinIO + createbucket + Nessie (in-memory store, S3 warehouse)
  nessie/application.properties  # Nessie catalog config (S3/MinIO warehouse + credentials)
  .env.example                   # BH_-prefixed: NATS_URL, NESSIE_*, S3_* (MinIO), WORKER_MODEL, CLAUDE_CODE_OAUTH_TOKEN (no API key)
  README.md                      # quickstart
  rules/gate_policy.v1.json      # tier defs, risk fn weights, promotion thresholds
  contracts/customers.json       # data contract (schema + DQ rules + sensitivity labels)
  src/branch_harness/
    __init__.py  config.py       # settings via pydantic-settings
    models.py                    # TaskSpec, VendedCredential, RiskScore, Verdict, Lease...
    fabric.py                    # JetStream: create streams TASKS/BRANCH_EVENTS/GATE/AUDIT + KV leases/gatestate
    catalog.py                   # PyIceberg RestCatalog per-branch (uri .../iceberg/{ref}); create_branch, merge_branch (Nessie API v2), branch_head, diff_branch, scan_table
    signing.py                   # ed25519 sign/verify (cryptography or pynacl)
    evidence.py                  # content-addressed local store ./evidence/<sha256>
    orchestrator.py              # dispatch signed TaskSpec to tasks.dispatch.{domain}; consume gate.verdicts
    provisioner.py               # on dispatch: create branch from main@pinned, write lease KV (TTL), issue VendedCredential
    worker.py                    # ClaudeSDKClient with create_sdk_mcp_server(branch tools); allowed_tools = mcp__branch__* only
    runner.py                    # freeze (gatestate CAS open->frozen + revoke lease), verify head, risk score, run tiers, sign+publish verdict, store evidence
    promoter.py                  # on signed PASS: verify sig, Nessie merge with source-hash pin; gatestate->promoted. FAIL->rejected
    surveyor.py                  # reconcile branches.*.events claims vs Nessie commit log; emit audit.divergence.*
    janitor.py                   # lease-expiry consumer: discard abandoned branches
    auditor.py                   # durable consumer on audit.>: build ledger task->branch->commits->verdict->merge
    tiers/tier0_structural.py  tier1_dq.py  tier2_stats.py
    cli.py                       # up | bootstrap | demo | worker | runner ...
  scripts/bootstrap.py           # init JetStream + KV, seed main `customers` table from contract
  tests/ test_risk_score.py test_tiers.py test_signing.py
```

Dependencies (uv): `pyiceberg[pyarrow]`, `s3fs` (Nessie vends `FsspecFileIO` for S3 IO),
`httpx` (Nessie API v2), `duckdb`, `nats-py`, `claude-agent-sdk`, `pydantic`/
`pydantic-settings`, `cryptography`; `pytest` in the `dev` extra. Model: `claude-opus-4-8`
(configurable) for the worker. Infra containers: `minio/minio`, `minio/mc` (bucket init),
`ghcr.io/projectnessie/nessie:0.104.2`.

## Build order

1. **Infra + config** — `docker-compose.yml` runs **MinIO** (S3 warehouse), a one-shot
   `minio/mc` **createbucket** step (bucket `warehouse`), and **Nessie** (in-memory version
   store) with its catalog config in `nessie/application.properties` (S3 endpoint,
   path-style access, and the warehouse credentials referenced by URN from
   `nessie.catalog.secrets.*`). `config.py` carries the S3 client-IO settings; PyIceberg
   gets `s3.endpoint`/`s3.access-key-id`/`s3.secret-access-key`/`s3.region`/
   `s3.path-style-access`. `scripts/bootstrap.py` creates JetStream streams/KV and seeds
   `main.customers` from `contracts/customers.json`. Native `nats-server -js`.
2. **Catalog + fabric primitives** — `catalog.py` (per-branch `RestCatalog`, branch
   create/merge via Nessie API v2, head hash, diff, table scan), `fabric.py`, `models.py`,
   `signing.py`, `evidence.py`. Reuse PyIceberg's `RestCatalog` and Nessie's native merge
   (CAS on target head) rather than hand-rolling.
3. **Happy-path loop** — provisioner → worker → runner (tier0–2) → promoter, wired over
   NATS per §6. Worker gets branch-scoped MCP tools (`write_rows`, `run_sql`, `read_main`)
   built with `@tool` + `create_sdk_mcp_server`; `ClaudeAgentOptions.allowed_tools` limited
   to `mcp__branch__*` (no default tools) — this is the P3 enforcement surface. Each tool
   validates the `VendedCredential` against KV `leases` (valid + not frozen) before writing.
4. **Observability + gate mechanics** — surveyor, janitor, auditor; freeze-before-evaluate,
   CAS merge with evaluated-head pin (TB3/TB4), risk-scored tier depth (P6), verdict rule
   stamping (P7).
5. **Demo + a deliberate FAIL** — `cli.py demo` runs a clean task (PASS→merge) and a second
   task whose prompt induces a contract violation (dup id / null email) to exercise
   reject-and-retain, plus a surveyor divergence example.

## Reuse / key APIs (verified this session)

- Claude Agent SDK: `from claude_agent_sdk import query, ClaudeAgentOptions, ClaudeSDKClient, tool, create_sdk_mcp_server`. Tool naming for allowlist is `mcp__<server>__<tool>`. Restrict via `allowed_tools=[...]` + `mcp_servers={"branch": server}`; do **not** grant default tools.
- Worker auth: SDK uses the Claude Code credential chain. Run `claude setup-token` once (Pro/Max OAuth) and export `CLAUDE_CODE_OAUTH_TOKEN`; `config.py` loads it and ensures `ANTHROPIC_API_KEY` is not set in the worker's environment (an API key would take precedence). No change to the SDK call sites — auth is entirely env-driven.
- Nessie exposes an Iceberg REST catalog with the reference in the URI prefix (`http://localhost:19120/iceberg/{ref}`, slashed refs URL-encoded); default port 19120. Branch create/merge use Nessie API v2 REST (`POST /trees`, `POST /trees/main@{hash}/history/merge`) — merge is CAS on the target head; pin the evaluated source hash to close TOCTOU.
- Nessie catalog + MinIO: warehouse `s3://warehouse`; catalog config via a mounted properties file with `smallrye.config.mapping.validate-unknown=false` so the inline S3 secret (`nessie.catalog.secrets.access-key.{name,secret}`, referenced by URN) is accepted from the file. Nessie vends `py-io-impl: FsspecFileIO` to clients (server override wins), so PyIceberg needs `s3fs`.
- `claude-api` skill note: it covers the Messages API, **not** the Agent SDK — the worker uses `claude-agent-sdk` (separate package), so follow `code.claude.com/docs/en/agent-sdk` for worker specifics.

## Verification (end-to-end)

1. `nats-server -js &` and `docker compose up -d` (OrbStack backend; MinIO on :9000/:9001,
   bucket `warehouse` created, Nessie healthy on :19120).
2. `python scripts/bootstrap.py` → confirm streams/KV exist (`nats stream ls`) and
   `main.customers` seeded (PyIceberg scan returns rows).
3. `python -m branch_harness demo` and observe, in order:
   branch `agent/{task-id}` created → worker commits surface on `branches.*.events` →
   runner freezes (KV `gatestate`=frozen, lease revoked) → risk score + tier0–2 results →
   signed verdict on `gate.verdicts` → promoter merges (Nessie head advances) → `main`
   now contains the new rows → auditor prints the ledger chain.
4. Run the FAIL task → verdict `FAIL`, branch retained, `main` unchanged.
5. `pytest` for `risk_score`, tier logic, and signature verify/reject.
6. Corrupt one agent progress claim to confirm the surveyor emits `audit.divergence.*`.

## Explicitly deferred (v2)

Real scoped-credential vending (STS / per-branch S3-prefix tokens; v1 uses static MinIO
warehouse creds behind the checked capability); tiers 3 (policy-as-code) / 4 (LLM judge,
must be a different model family than the worker per TB4) / 5 (human queue); the meta-gated,
forward-only amendment flow; transparency-log verdict countersigning (D3).
