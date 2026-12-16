"""Validate every recorded transition before replay or append."""
from dataclasses import asdict, dataclass
from pathlib import Path
import re

from .storage import commit, read


class Divergence(ValueError):
    """The supplied plan no longer matches its recorded prefix."""


@dataclass(frozen=True)
class Operation:
    execution: str
    position: int
    name: str
    digest: str


@dataclass(frozen=True)
class Event:
    op: Operation
    attempt: int
    kind: str
    value: str | None = None


def validate(events: list[Event]) -> dict[int, Event]:
    """A single sequential execution with zero-based positions."""
    latest = {}
    prev = None
    for event in events:
        op = event.op
        if (not isinstance(op.execution, str) or not op.execution
                or not isinstance(op.name, str) or not op.name
                or type(op.position) is not int or type(event.attempt) is not int
                or not isinstance(op.digest, str)
                or not re.fullmatch("[0-9a-f]{64}", op.digest)):
            raise ValueError("Invalid operation identity")
        if event.kind == "DONE":
            if not isinstance(event.value, str) or not event.value:
                raise ValueError("Completion requires a nonempty result")
        elif event.value is not None:
            raise ValueError("Only completed events can carry results")
        if prev is None or prev.kind == "DONE":
            valid = (event.kind == "START" and event.attempt == 1
                     and op.position == len(latest)
                     and (prev is None or op.execution == prev.op.execution))
        elif prev.kind == "START":
            valid = (op == prev.op and event.attempt == prev.attempt
                     and event.kind in {"DONE", "FAILED", "INTERRUPTED"})
        else:
            valid = (op == prev.op and event.kind == "START"
                     and event.attempt == prev.attempt + 1)
        if not valid:
            raise ValueError(f"Invalid transition at position {op.position}")
        latest[op.position] = event
        prev = event
    return latest


class Journal:
    def __init__(self, path: Path, policy: str):
        self.path = path
        self.policy = policy
        state = read(path, {"policy": policy, "events": []})
        if state["policy"] != policy:
            raise Divergence("Recovery policy changed")
        self.events = [Event(op=Operation(**row["op"]), attempt=row["attempt"],
                             kind=row["kind"], value=row["value"])
                       for row in state["events"]]
        self.latest = validate(self.events)

    def check_plan(self, plan: list[Operation]) -> None:
        for position, event in self.latest.items():
            if position >= len(plan) or plan[position] != event.op:
                raise Divergence(f"Operation mismatch at position {position}")

    def record(self, *events: Event) -> None:
        candidate = self.events + list(events)
        latest = validate(candidate)
        commit(self.path, {"policy": self.policy,
                           "events": [asdict(e) for e in candidate]})
        self.events, self.latest = candidate, latest
