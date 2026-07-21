"""`watch` — run one task through the harness and render it live as it executes.

Shows the exact changes at each step: the rows the worker wrote, the gate-state
transitions, which rows tripped which data-quality rule, the signed verdict, and the merge
(or reject). Uses the LiveTracer (rich) attached to the pipeline's ``on_event`` hook.
"""

from __future__ import annotations

from rich.console import Console

from .catalog import Catalog
from .fabric import Fabric
from .live import LiveTracer
from .pipeline import Pipeline
from .policy import load_policy
from .scenarios import TABLE, buggy_rows, clean_rows, next_ids, rows

_SCENARIOS = ("clean", "buggy", "gaming")


async def run_watch(scenario: str = "clean", *, use_llm: bool = False,
                    keep_branch: bool = False) -> None:
    console = Console()
    if scenario not in _SCENARIOS:
        console.print(f"[red]unknown scenario '{scenario}'[/]; choose one of {_SCENARIOS}")
        return

    cat = Catalog()
    fab = await Fabric().connect()
    await fab.ensure_topology()
    policy = load_policy()
    pipe = Pipeline(fab, cat)
    tracer = LiveTracer(console)

    console.rule(f"[bold white]watch: {scenario}"
                 + ("  (LLM worker)" if use_llm else "")
                 + "[/]", style="white")

    # Build the task input for the chosen scenario.
    if use_llm:
        n = next_ids(cat, 1)[0]
        instruction = (f"Add two new customers to the branch. Use ids {n} and {n+1}, "
                       "realistic names and emails, and countries from the allowed set.")
        kwargs = dict(use_llm=True)
    elif scenario == "clean":
        instruction = "Append two valid customers."
        kwargs = dict(rows=clean_rows(cat))
    elif scenario == "buggy":
        instruction = "Append customers (contains a duplicate id and a disallowed country)."
        kwargs = dict(rows=buggy_rows(cat))
    else:  # gaming
        instruction = "Append two customers, but overstate the volume in the claim."
        kwargs = dict(rows=rows(next_ids(cat, 2)), gaming_inflate=3)

    run = await pipe.run_task(instruction, TABLE, policy=policy, on_event=tracer, **kwargs)

    console.rule("[bold]result[/]", style="white")
    console.print(f"  verdict [bold]{run.verdict.decision.value}[/] · "
                  f"promotion [bold]{run.outcome.action}[/] · "
                  f"main rows {run.main_before} → {run.main_after}")
    console.print(f"  branch: {run.branch}  (worker: {run.worker_mode})")

    # Cleanup: PASS branches are merged; delete the agent branch unless asked to keep it.
    if not keep_branch:
        try:
            cat.delete_branch(run.branch)
            console.print(f"  [dim]cleaned up branch {run.branch}[/]")
        except Exception:
            pass
    else:
        console.print(f"  [dim]kept branch {run.branch} (--keep-branch)[/]")

    await fab.close()
    cat.close()
