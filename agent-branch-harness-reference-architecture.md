# Reference Architecture: Branch-Sandboxed Agents with Evaluator-Gated Promotion

**Version:** 0.3 (draft)
**Status:** For review
**Author:** Ioan Salau
**Scope:** Agentic workloads whose primary output is data materialized in a lakehouse, contained by catalog branches and gated at merge. Agents whose primary output is external action (API side effects, messaging, payments) are covered by the companion document, *Reference Architecture: Command-Gated Agent Actions* — same harness discipline, different substrate. Both architectures share the coordination fabric, harness rule store, amendment loop, and audit chain when deployed together.

---

## 1. Purpose

Define a reference architecture in which AI agents perform data work inside catalog-level branches of a lakehouse, with promotion to the production branch controlled exclusively by a versioned, tiered evaluation harness. The architecture enforces agent containment cryptographically (scoped vended credentials) rather than behaviorally (prompts, conventions), and implements forward-only governance amendment.

## 2. Architectural principles

| # | Principle | Consequence |
|---|-----------|-------------|
| P1 | The catalog is the sole source of truth for data state | Messages never carry authoritative table state; they carry references (branch, commit hash) into catalog truth |
| P2 | The fabric (NATS JetStream) is the sole source of truth for intent and lifecycle | Task assignment, leases, gate state, and audit trail live on streams/KV, not in the catalog |
| P3 | Containment is cryptographic, not behavioral | Agents hold no storage credentials; all access flows through catalog credential vending scoped to a branch |
| P4 | Evaluate artifacts, never narratives | The harness inspects materialized branch state; agent self-reports are non-authoritative telemetry |
| P5 | Separation of evaluate and promote | The harness runner (read-only) and the promoter (sole merge principal) are distinct identities |
| P6 | Proportionate gating | Evaluation tier depth is a function of a risk score computed from the change diff, not from agent claims |
| P7 | Forward-only amendment | Gate policy is versioned; failures produce rule additions through a meta-gated amendment flow; verdicts record the rule version that judged them |
| P8 | Write-partitioned topology | The orchestrator's data-ownership map guarantees no two concurrent branches write the same table (merge conflicts are coordination escalations, not routine events) |

## 3. Component catalog

### 3.1 Orchestrator (control plane)
- **Responsibilities:** Task decomposition; maintenance of the data-ownership map (table → task write-allowlist); dispatch of signed task specs; conflict escalation handling.
- **Interfaces:** Publishes to `tasks.dispatch.{domain}`; consumes `gate.verdicts`, conflict events; reads harness rule store (read-only).
- **Trust:** Trusted for planning; holds no data-plane write capability.

### 3.2 Branch provisioner (control plane)
- **Responsibilities:** On dispatch: create branch `agent/{task-id}` from `main@{pinned-commit}`; write lease to KV `leases.{branch}` with TTL; register catalog grant binding agent identity → (write: branch namespace; read: main@pinned or task-specified tag).
- **Interfaces:** Catalog admin API (branch create only); JetStream KV.
- **Trust:** Trusted, minimal-surface service. Cannot merge; cannot read data.

### 3.3 Agent workers (execution plane)
- **Responsibilities:** Perform the data task within the branch; publish progress claims and the terminal `gate.requests` message.
- **Identity:** Workload identity (SPIFFE SVID or platform equivalent). Holds zero long-lived storage credentials.
- **Interfaces:** Catalog REST (auth → vended, branch-scoped, short-TTL storage token); JetStream (task consumer, event publisher).
- **Trust:** **Untrusted.** All containment guarantees must hold under arbitrary agent behavior.

### 3.4 Iceberg catalog with branch semantics (data plane)
- **Responsibilities:** Namespace resolution; atomic commit (CAS on metadata pointer); branch/tag references; merge execution; grant evaluation; credential vending; access audit.
- **Implementation options:** Nessie (native branch/merge, fronted by Iceberg REST); Unity Catalog or Polaris as governance plane with branch semantics as they mature (see decision log D1).
- **Trust:** Trusted policy enforcement point. The single choke point of the data plane.

### 3.5 Harness runner (evaluation plane)
- **Responsibilities:** On `gate.requests`: freeze the branch (revoke agent write lease via KV CAS + catalog grant revocation); compute risk score from the branch diff; execute evaluation tiers to the required depth; publish signed verdict.
- **Access:** Read-only on the branch and on main. No merge capability. No agent-authored free text in evaluator context without sanitization; judge-model tier uses a different model family than worker agents.
- **Trust:** Trusted evaluator; deliberately capability-limited (P5).

### 3.6 Promoter (evaluation plane)
- **Responsibilities:** On a signed PASS verdict: execute the catalog merge with a CAS precondition on the evaluated branch head hash. On FAIL: mark branch for retention (forensics) or expiry.
- **Trust:** **The only principal in the system with merge rights on main.** Acts solely on verified runner signatures.

### 3.7 Harness rule store (control plane)
- **Responsibilities:** Versioned gate policy: tier definitions, checks per tier, risk-score function, promotion thresholds. Amendment via meta-gated, forward-only flow (§8).
- **Implementation:** Itself a branch-gated table set (self-hosting) or a signed git repository; either way, versioned and immutable-history.

### 3.8 Surveyor (observability plane)
- **Responsibilities:** Reconcile agent-claimed events against catalog commit truth; emit divergence telemetry. Divergence between narrative and artifact is a first-class alarm (agent malfunction or gaming attempt).
- **Interfaces:** Consumes `branches.*.events` and catalog commit log; publishes `audit.divergence.*`.

### 3.9 Auditor + janitor (observability plane)
- **Auditor:** Durable consumer on `audit.>`; builds the ledger chain task → branch → commits → eval report → merge commit.
- **Janitor:** Lease-expiry consumer; discards abandoned branches, triggers snapshot expiry / orphan-file GC subject to retention tags (§11.2).

## 4. NATS JetStream specification

### 4.1 Subjects

| Subject | Purpose | Payload (references only, per P1) |
|---|---|---|
| `tasks.dispatch.{domain}` | Task assignment | task-id, signed spec, data contract, write-allowlist, fork commit, eval-spec version |
| `branches.{branch}.events` | Commit notifications | branch, commit hash, tables touched, row delta |
| `gate.requests` | Promotion request | branch, head hash, task-id |
| `gate.verdicts` | Signed verdicts | head hash, tier results ref, decision, rule version, runner signature |
| `audit.>` | Mirror of all of the above + access events | — |

### 4.2 Streams

| Stream | Subjects | Retention | Notes |
|---|---|---|---|
| `TASKS` | `tasks.dispatch.>` | WorkQueue | Exactly-one consumption per worker pool |
| `BRANCH_EVENTS` | `branches.>` | Interest | Short horizon; Surveyor + orchestrator consume |
| `GATE` | `gate.>` | Limits (long) | Verdicts are compliance artifacts |
| `AUDIT` | `audit.>` | Limits (multi-year) | Event-sourced system of record for *process* |

### 4.3 KV buckets

| Bucket | Key | Value | Semantics |
|---|---|---|---|
| `leases` | branch | agent identity, TTL, state | CAS transitions; expiry triggers janitor |
| `gatestate` | branch | `open → frozen → evaluating → promoted \| rejected` | CAS-enforced state machine; freeze is the first runner action |

### 4.4 Object store
Evaluation reports and evidence artifacts, content-addressed; verdicts reference them by hash.

## 5. Trust boundaries

| TB | Boundary | Enforcement |
|---|---|---|
| TB1 | Orchestrator → agent | Signed task specs; agents cannot self-assign scope |
| TB2 | Agent → catalog | AuthZEN-shaped decision (subject: agent SVID; resource: branch namespace; action; context: task-id, lease validity) → short-TTL storage token scoped to branch file prefixes |
| TB3 | Branch → main | Merge capability held only by promoter; merge executes with CAS precondition on evaluated head hash (TOCTOU closure) |
| TB4 | Agent ↔ evaluator | Freeze-before-evaluate; artifact-only evaluation; sanitized context; distinct judge model family |
| TB5 | Anyone → rule store | Amendments only via meta-gated flow; no direct mutation by any principal including orchestrator |

## 6. Primary flow (happy path)

1. Orchestrator publishes signed task spec to `tasks.dispatch.{domain}`.
2. Provisioner creates `agent/{task-id}` from `main@{pinned}`, writes lease, registers grant.
3. Worker consumes task; authenticates to catalog; receives branch-scoped vended credential; begins work. Each branch commit surfaces on `branches.{branch}.events`.
4. Worker publishes `gate.requests` with branch head hash.
5. Runner: CAS `gatestate` → `frozen`; revokes write lease/grant; verifies head hash unchanged; computes risk score from diff (tables touched, row delta, schema changes, sensitivity labels crossed).
6. Runner executes tiers to required depth (§7); publishes signed verdict to `gate.verdicts`; stores evidence in object store.
7. On PASS: promoter merges with CAS precondition on evaluated head; `gatestate` → `promoted`. On FAIL: `rejected`; branch retained per retention policy or expires via janitor.
8. Auditor appends ledger chain; Surveyor reconciles claims vs. commits throughout; failures feed the amendment flow (§8).

## 7. Evaluation tiers

| Tier | Class | Examples | Cost |
|---|---|---|---|
| 0 | Structural | Schema diff vs. data contract; partition spec conformance | Trivial |
| 1 | Deterministic DQ | SQL assertions, row counts, uniqueness, referential integrity | Low |
| 2 | Statistical | Distribution drift vs. main; volume anomaly; null-rate shift | Medium |
| 3 | Policy-as-code | Sensitivity-label propagation; masking presence; retention conformance (OPA/Cedar class) | Medium |
| 4 | Semantic / judge | LLM-judge on sampled records against task intent; different model family than workers | High |
| 5 | Human review | Queue with evidence bundle | Highest |

Tier depth = f(risk score). Risk score inputs come exclusively from the diff and the estate's sensitivity metadata — never from agent self-assessment (P6).

## 8. Amendment flow (Evolutionary Harness loop)

1. Failure source: rejected branch taxonomy, production incident bisected to a merge, or Surveyor divergence pattern.
2. Rule proposal drafted (human or agent-assisted), referencing the failure evidence bundle.
3. Meta-gate: proposal evaluated for false-positive cost against historical branch corpus; reviewed; approved.
4. Rule lands as a **new version** of gate policy. No in-place edits; no deletions without compensating controls (forward-only).
5. Every subsequent verdict records the rule version; retrospective query "would rules@vN have caught merge M" is always answerable.

## 9. Threat model (abbreviated)

| Threat | Vector | Mitigation |
|---|---|---|
| Agent writes to main | Direct storage access | No storage creds held; vended tokens scoped to branch prefixes, TTL minutes (TB2) |
| Agent merges own branch | Catalog merge API | Merge capability restricted to promoter identity (TB3) |
| Commit-after-evaluation | Append between verdict and merge | Freeze (lease revocation) + CAS merge precondition on evaluated head (TB3, TB4) |
| Gate gaming via narrative | Prompt-injection into evaluator | Artifact-only evaluation; context sanitization; distinct judge model family (TB4) |
| Evaluator compromise | Runner subverted | Runner is read-only; promoter verifies signature; promoter compromise required additionally for bad merge (P5) |
| Rule regression | Weakening gate policy | Meta-gated, forward-only amendments; versioned verdicts (TB5, P7) |
| Credential exfiltration | Token theft from worker | Short TTL; prefix scoping; catalog access audit; anomaly detection on vend patterns |
| Poisoned reads | Main mutates mid-task | Reads pinned to fork commit/tag |
| Storage-cost DoS | Abandoned branches pin files | Lease TTL + janitor; compaction and snapshot-expiry SLOs |
| Cross-branch interference | Two agents write one table | Orchestrator write-partitioning (P8); residual conflicts fail the merge safely and escalate |

## 10. Decision log

| ID | Decision | Options | Status |
|---|---|---|---|
| D1 | Branching catalog | Nessie (native, primary-catalog commitment) vs. Unity/Polaris (governance depth, branch semantics maturing) | v1: Nessie fronted by Iceberg REST for engine portability; revisit as branch semantics land upstream |
| D2 | Delete strategy on branches | Copy-on-write vs. merge-on-read | MoR during agent work (write speed), mandatory compaction before merge evaluation (read-consistent gate) |
| D3 | Verdict signing | Runner key vs. transparency-log countersigning | v1 runner key; log countersigning as hardening milestone |
| D4 | Read governance inside branch | All-of-main read vs. purpose-scoped read grants | Purpose-scoped (prepare/execute shape); task spec declares read set |

## 11. Known limitations and open issues

1. **Merge granularity.** Catalog-level merges conflict per table, not per row. Mitigated by P8; residual conflicts are coordination events. Do not promise row-level three-way merge.
2. **Erasure vs. immutability.** Right-to-erasure requires rewrite-and-vacuum across all branches/tags referencing the record. Erasure jobs are themselves gate-passing branch operations; retention tags must be inventoried before GC.
3. **Action-agents.** External side effects have no branch. Covered by the companion document (*Command-Gated Agent Actions*): the agent emits fully-specified command events to a stream, a harness evaluates them, and a sole-credential-holder executor performs the call hash-bound to the validated payload — the API call as the merge equivalent.
4. **Compaction discipline.** MoR delete accumulation and small files degrade both agents and evaluators; compaction/expiry are SLO-bearing operations, not best-effort.
5. **Catalog availability.** The choke point is also a SPOF; HA and commit-latency budgets required (every agent commit and every vend transits it).

## 12. Glossary alignment (series terminology)

| Series term | Architecture element |
|---|---|
| Dark cell | Agent branch |
| Cell wall | Branch-scoped vended credential |
| Lit floor's door | Evaluator-gated merge |
| Gameable gate hardening | TB4 (artifact-only, isolated evaluation) |
| Proportionate autonomy | Risk-scored tier depth (§7) |
| Evolutionary harness | Amendment flow (§8) |

