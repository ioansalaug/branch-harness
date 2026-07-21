"""Step events for the live run visualizer.

The pipeline and runner emit ``StepEvent``s as a task flows through the harness; a renderer
(see ``live.py``) consumes them. The event stream is optional — passing ``on_event=None``
(the default) leaves the non-interactive behavior unchanged.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable


class StepKind(str, Enum):
    DISPATCH = "dispatch"
    BRANCH = "branch"
    WORK = "work"
    FREEZE = "freeze"
    RISK = "risk"
    TIER = "tier"
    VERDICT = "verdict"
    PROMOTE = "promote"
    SURVEY = "survey"


class Phase(str, Enum):
    START = "start"   # step began (renderer may show a spinner)
    END = "end"       # step finished (renderer shows the result + data)


class Status(str, Enum):
    RUNNING = "running"
    OK = "ok"
    FAIL = "fail"
    WARN = "warn"


@dataclass
class StepEvent:
    kind: StepKind
    title: str
    phase: Phase = Phase.END
    status: Status = Status.OK
    detail: str = ""
    data: dict[str, Any] = field(default_factory=dict)


# A sink for events. Synchronous by design: the pipeline is sequential, so the renderer can
# print as each event arrives.
OnEvent = Callable[[StepEvent], None]


def emit(on_event: OnEvent | None, event: StepEvent) -> None:
    if on_event is not None:
        on_event(event)
