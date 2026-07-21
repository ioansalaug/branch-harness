"""Live terminal renderer for a single run's StepEvents (rich).

Prints each step as it happens — a rule header, the concrete change (rows added, offending
rows, gate transition), and a status icon. Long steps (the worker, especially ``--llm``)
emit a START event; the tracer shows a spinner until the matching END arrives, so scrollback
stays intact and minutes-long agent turns render cleanly.
"""

from __future__ import annotations

from typing import Any

from rich.console import Console
from rich.table import Table

from .events import Phase, Status, StepEvent, StepKind

_ICON = {Status.OK: "[green]✓[/]", Status.FAIL: "[red]✗[/]",
         Status.WARN: "[yellow]⚠[/]", Status.RUNNING: "[cyan]…[/]"}
_RULE_STYLE = {Status.OK: "green", Status.FAIL: "red", Status.WARN: "yellow",
               Status.RUNNING: "cyan"}
_STEP_NO = {
    StepKind.DISPATCH: 1, StepKind.BRANCH: 2, StepKind.WORK: 3, StepKind.FREEZE: 4,
    StepKind.RISK: 5, StepKind.TIER: 6, StepKind.VERDICT: 7, StepKind.PROMOTE: 8,
    StepKind.SURVEY: 9,
}


class LiveTracer:
    def __init__(self, console: Console | None = None) -> None:
        self.console = console or Console()
        self._status = None  # active spinner context, if any

    # The event sink passed as `on_event`.
    def __call__(self, ev: StepEvent) -> None:
        if ev.phase is Phase.START:
            self._begin(ev)
        else:
            self._end(ev)

    def _begin(self, ev: StepEvent) -> None:
        self._stop_spinner()
        n = _STEP_NO.get(ev.kind, "•")
        self.console.rule(f"[bold]{n}. {ev.title}[/]", style="cyan", align="left")
        # Spinner while the step runs (e.g. the worker/agent).
        self._status = self.console.status(f"[cyan]{ev.detail or 'running…'}[/]", spinner="dots")
        self._status.__enter__()

    def _end(self, ev: StepEvent) -> None:
        self._stop_spinner()
        # If no START preceded this (short step), print the rule now. Tiers share step 6,
        # so label them by title only rather than repeating "6." three times.
        if ev.kind not in (StepKind.WORK,):
            if ev.kind is StepKind.TIER:
                heading = ev.title
            else:
                heading = f"{_STEP_NO.get(ev.kind, '•')}. {ev.title}"
            self.console.rule(f"[bold]{heading}[/]", style=_RULE_STYLE[ev.status], align="left")
        icon = _ICON[ev.status]
        if ev.detail:
            self.console.print(f"  {icon} {ev.detail}")
        else:
            self.console.print(f"  {icon}")
        self._render_data(ev)

    def _stop_spinner(self) -> None:
        if self._status is not None:
            self._status.__exit__(None, None, None)
            self._status = None

    # --- per-kind data rendering -------------------------------------------------------

    def _render_data(self, ev: StepEvent) -> None:
        d = ev.data
        if ev.kind is StepKind.DISPATCH:
            self._kv({"task": d.get("task_id"), "domain": d.get("domain"),
                      "write-allowlist": ", ".join(d.get("write_allowlist", [])),
                      "fork commit": _short(d.get("fork_commit"))})
        elif ev.kind is StepKind.BRANCH:
            self._kv({"branch": d.get("branch"), "from": _short(d.get("fork_commit"))})
        elif ev.kind is StepKind.WORK:
            rows = d.get("appended_rows", [])
            mode = f"  (agent: {d.get('worker_mode')})" if d.get("worker_mode") else ""
            self.console.print(f"  rows appended by worker: [bold]{d.get('appended', len(rows))}[/]{mode}")
            if d.get("dup_keys"):
                self.console.print(f"    [dim]{d.get('new_keys')} new id, "
                                   f"{d.get('dup_keys')} duplicate-key (id already on main@fork)[/]")
            if rows:
                self._rows_table(rows, title="rows appended (branch − fork)",
                                 mark_new_key=bool(d.get("dup_keys")))
        elif ev.kind is StepKind.FREEZE:
            self._kv({"gate": " → ".join(d.get("transitions", [])),
                      "lease": d.get("lease_state", ""),
                      "evaluated head": _short(d.get("head")),
                      "head unchanged": _yn(d.get("head_matches"))})
        elif ev.kind is StepKind.RISK:
            self._kv({"tables touched": d.get("tables_touched"), "row Δ": d.get("row_delta"),
                      "schema Δ": _yn(d.get("schema_changed")), "PII touched": _yn(d.get("pii"))})
            self.console.print(f"  score [bold]{d.get('score')}[/] → required tiers: "
                               f"{', '.join(d.get('required_tiers', []))}")
        elif ev.kind is StepKind.TIER:
            self._tier_checks(d.get("checks", []))
            off = d.get("offending", [])
            if off:
                self._rows_table(off, title="offending rows")
        elif ev.kind is StepKind.VERDICT:
            self._kv({"decision": d.get("decision"), "rule": d.get("rule_version"),
                      "evidence": _short(d.get("evidence_hash")),
                      "signature valid": _yn(d.get("sig_valid"))})
        elif ev.kind is StepKind.PROMOTE:
            self._kv({"action": d.get("action"),
                      "main rows": f"{d.get('main_before')} → {d.get('main_after')}",
                      "merged head": _short(d.get("merged_hash")) if d.get("merged_hash") else "—"})
        elif ev.kind is StepKind.SURVEY:
            if d.get("divergence"):
                self._kv({"claimed": d.get("claimed"), "observed": d.get("observed")})
            else:
                self.console.print("  claims reconcile with catalog truth")

    # --- helpers -----------------------------------------------------------------------

    def _kv(self, pairs: dict[str, Any]) -> None:
        for k, v in pairs.items():
            if v is None or v == "":
                continue
            self.console.print(f"    [dim]{k}:[/] {v}")

    def _rows_table(self, rows: list[dict], title: str, mark_new_key: bool = False) -> None:
        if not rows:
            return
        # Never render the internal _new_key tag as a data column.
        cols = [c for c in rows[0].keys() if c != "_new_key"]
        t = Table(title=title, title_style="dim", show_edge=True, header_style="bold")
        if mark_new_key:
            t.add_column("kind")
        for c in cols:
            t.add_column(str(c))
        for r in rows[:12]:
            prefix = []
            if mark_new_key:
                prefix = ["[green]new[/]" if r.get("_new_key") else "[yellow]dup-key[/]"]
            t.add_row(*prefix, *[_cell(r.get(c)) for c in cols])
        if len(rows) > 12:
            span = len(cols) + (1 if mark_new_key else 0)
            t.add_row(*["…"] + [""] * (span - 1))
        self.console.print(t)

    def _tier_checks(self, checks: list[dict]) -> None:
        # Compact: passing tier -> one summary line; failing tier -> only the failing checks.
        failing = [c for c in checks if not c.get("ok", True)]
        if not failing:
            self.console.print(f"    [dim]{len(checks)}/{len(checks)} checks passed[/]")
            return
        for c in failing:
            label = c.get("rule") or c.get("check") or c.get("column") or "check"
            extra = {k: v for k, v in c.items()
                     if k not in ("ok", "rule", "check", "offending", "kind")}
            detail = "  ".join(f"{k}={v}" for k, v in extra.items())
            self.console.print(f"    [red]fail[/] {label}" + (f"  [dim]{detail}[/]" if detail else ""))


def _short(h: Any) -> str:
    s = str(h) if h is not None else ""
    return s[:12] if s else ""


def _yn(b: Any) -> str:
    return "yes" if b else "no"


def _cell(v: Any) -> str:
    if v is None:
        return "[red]NULL[/]"
    return str(v)
