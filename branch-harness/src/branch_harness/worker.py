"""Agent worker (§3.3) — untrusted execution plane.

The worker performs the data task inside its branch. Containment (P3) is enforced by
construction: the Claude Agent SDK agent is given *only* two branch-scoped in-process MCP
tools and no filesystem/bash/network tools. Every write passes through ``guarded_append``,
which refuses unless the vended credential is unexpired, the KV lease is ACTIVE (not frozen
by the runner), and the target table is in the write-allowlist. When the runner freezes the
branch, the very next tool call is denied — this is the local stand-in for revoking a
short-TTL storage token (TB2).
"""

from __future__ import annotations

import datetime as dt
import json
import os
from dataclasses import dataclass

import pyarrow as pa

from .catalog import Catalog
from .contract import Contract
from .fabric import Fabric, branch_events_subject
from .models import CommitEvent, VendedCredential

BUILTIN_TOOLS_TO_BLOCK = [
    "Bash", "Read", "Write", "Edit", "MultiEdit", "Glob", "Grep",
    "WebFetch", "WebSearch", "Task", "TodoWrite", "NotebookEdit", "KillShell",
]


@dataclass
class WorkerContext:
    catalog: Catalog
    fabric: Fabric
    cred: VendedCredential
    branch: str
    table: str
    contract: Contract

    @property
    def agent_id(self) -> str:
        return self.cred.agent_id


class ContainmentError(RuntimeError):
    pass


async def _check_capability(ctx: WorkerContext) -> None:
    """The cell wall (P3/TB2). Raises ContainmentError if the write is not permitted."""
    if ctx.cred.expired():
        raise ContainmentError("vended credential expired")
    if ctx.table not in ctx.cred.write_tables:
        raise ContainmentError(f"table {ctx.table} not in vended write set {ctx.cred.write_tables}")
    lease = await ctx.fabric.get_lease(ctx.branch)
    if not ctx.fabric.lease_valid(lease):
        raise ContainmentError(f"lease for {ctx.branch} is not ACTIVE (frozen or expired)")


def _rows_to_arrow(rows: list[dict], contract: Contract) -> pa.Table:
    schema = contract.arrow_schema()
    cols: dict[str, list] = {name: [] for name in contract.columns()}
    for r in rows:
        for name in contract.columns():
            v = r.get(name)
            if name == "signup_ts" and isinstance(v, str):
                v = dt.datetime.fromisoformat(v.replace("Z", "+00:00")).replace(tzinfo=None)
            cols[name].append(v)
    return pa.table(cols, schema=schema)


async def guarded_append(ctx: WorkerContext, rows: list[dict]) -> str:
    """Append rows to the branch table through the capability check. Publishes a
    CommitEvent (agent-claimed telemetry) and returns the new branch head hash."""
    await _check_capability(ctx)
    arrow = _rows_to_arrow(rows, ctx.contract)
    tbl = ctx.catalog.load_table(ctx.branch, ctx.table)
    tbl.append(arrow)
    head = ctx.catalog.ref_head(ctx.branch)
    event = CommitEvent(
        branch=ctx.branch,
        commit_hash=head,
        tables_touched=[ctx.table],
        row_delta=len(rows),
        claimed_by=ctx.agent_id,
    )
    await ctx.fabric.publish(branch_events_subject(ctx.branch), event)
    return head


def read_main_summary(ctx: WorkerContext, limit: int = 5) -> str:
    """Read set (D4): a purpose-scoped view of `main` — schema, contract rules, a sample."""
    tbl = ctx.catalog.scan_arrow(ctx.cred.read_ref, ctx.table)
    sample = tbl.slice(0, limit).to_pylist()
    for row in sample:
        for k, v in list(row.items()):
            if isinstance(v, dt.datetime):
                row[k] = v.isoformat()
    return json.dumps(
        {
            "table": ctx.table,
            "row_count_main": tbl.num_rows,
            "columns": [{"name": c["name"], "type": c["type"], "required": c.get("required", False)}
                        for c in ctx.contract.schema],
            "dq_rules": ctx.contract.dq_rules,
            "sample_rows": sample,
        },
        default=str,
    )


# --- scripted worker (no LLM) — used by tests and token-less runs ----------------------


async def run_scripted(ctx: WorkerContext, rows: list[dict]) -> str:
    """Deterministic worker: append the given rows via the same guarded path."""
    return await guarded_append(ctx, rows)


async def run_scripted_gaming(ctx: WorkerContext, rows: list[dict], inflate: int) -> str:
    """A worker that writes `rows` but PUBLISHES AN INFLATED claim (row_delta + inflate),
    modeling an agent gaming the narrative. The surveyor reconciles this claim against
    catalog truth and raises a divergence alarm."""
    await _check_capability(ctx)
    arrow = _rows_to_arrow(rows, ctx.contract)
    tbl = ctx.catalog.load_table(ctx.branch, ctx.table)
    tbl.append(arrow)
    head = ctx.catalog.ref_head(ctx.branch)
    event = CommitEvent(
        branch=ctx.branch, commit_hash=head, tables_touched=[ctx.table],
        row_delta=len(rows) + inflate, claimed_by=ctx.agent_id,
    )
    await ctx.fabric.publish(branch_events_subject(ctx.branch), event)
    return head


# --- LLM worker (Claude Agent SDK) -----------------------------------------------------


def _build_mcp_server(ctx: WorkerContext):
    from claude_agent_sdk import create_sdk_mcp_server, tool

    @tool("read_main_sample", "Read the production `main` table's schema, data-quality "
          "rules, and a small sample of rows.", {"limit": int})
    async def read_main_sample(args):
        text = read_main_summary(ctx, int(args.get("limit", 5)))
        return {"content": [{"type": "text", "text": text}]}

    @tool("append_customers", "Append new customer rows to THIS branch. Input `rows_json` "
          "is a JSON array of objects with keys id, name, email, country, signup_ts "
          "(ISO date).", {"rows_json": str})
    async def append_customers(args):
        try:
            rows = json.loads(args["rows_json"])
            head = await guarded_append(ctx, rows)
            return {"content": [{"type": "text",
                    "text": f"OK: appended {len(rows)} rows; branch head {head[:12]}"}]}
        except ContainmentError as e:
            return {"content": [{"type": "text", "text": f"DENIED by cell wall: {e}"}]}
        except Exception as e:  # surfaced back to the model so it can adjust
            return {"content": [{"type": "text", "text": f"ERROR: {type(e).__name__}: {e}"}]}

    return create_sdk_mcp_server("branch", "1.0.0", tools=[read_main_sample, append_customers])


async def run_llm(ctx: WorkerContext, instruction: str, model: str, oauth_env: dict[str, str]) -> None:
    from claude_agent_sdk import ClaudeAgentOptions, query

    # Apply OAuth-token auth for the SDK subprocess; ensure no API key shadows it.
    os.environ.pop("ANTHROPIC_API_KEY", None)
    if oauth_env.get("CLAUDE_CODE_OAUTH_TOKEN"):
        os.environ["CLAUDE_CODE_OAUTH_TOKEN"] = oauth_env["CLAUDE_CODE_OAUTH_TOKEN"]

    server = _build_mcp_server(ctx)
    system = (
        "You are a data worker operating INSIDE an isolated catalog branch. You may ONLY "
        "use the two provided branch tools. First call read_main_sample to learn the schema, "
        "the data-quality rules, and existing ids. Then call append_customers to add the "
        "requested new rows to your branch. Every row must satisfy the contract: unique new "
        "id (not already present), non-null name/email, and country in the allowed set. "
        "Do not attempt any other action. Report what you appended, then stop."
    )
    options = ClaudeAgentOptions(
        system_prompt=system,
        model=model,
        mcp_servers={"branch": server},
        allowed_tools=["mcp__branch__read_main_sample", "mcp__branch__append_customers"],
        disallowed_tools=BUILTIN_TOOLS_TO_BLOCK,
        permission_mode="bypassPermissions",
        max_turns=12,
    )
    async for _msg in query(prompt=instruction, options=options):
        pass  # progress messages are telemetry; artifacts are evaluated, not narratives (P4)
