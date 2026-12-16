"""Replay a small sequential plan with deterministic crash injection."""
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .index import Index, Rejected
from .journal import Event, Journal, Operation
from .storage import canonical, digest

POLICIES = ("naive", "keyed", "suppress")
FAILPOINTS = ("before-start-ack", "after-start", "after-effect", "after-done")


class Crash(Exception):
    """Drop the runner instance and reopen its files after this signal."""


@dataclass(frozen=True)
class Item:
    item_id: str
    payload: dict
    name: str = "append"


@dataclass(frozen=True)
class Outcome:
    receipts: tuple[str, ...]
    cache_hits: int
    status: str


def stable_id(execution: str, item: str) -> str:
    return digest([execution, item])[:16]


class Runner:
    """A runner owns one workflow directory. Resume using a fresh instance."""
    def __init__(self, folder: Path, policy: str, *, execution: str = "run-1",
                 max_attempts: int = 1,
                 id_source: Callable[[str, str], str] = stable_id):
        if policy not in POLICIES or not isinstance(execution, str) or not execution:
            raise ValueError("Invalid policy or execution")
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError("max_attempts must include at least the initial attempt")
        self.policy = policy
        self.execution = execution
        self.max_attempts = max_attempts
        self.id_source = id_source
        self.journal = Journal(folder / "workflow.json", policy)
        self.index = Index(folder / "index.json")

    def _plan(self, items: list[Item]) -> list[Operation]:
        plan = []
        seen = set()
        for item in items:
            if (not isinstance(item.item_id, str) or not item.item_id
                    or item.item_id in seen or not isinstance(item.name, str)
                    or not item.name or not isinstance(item.payload, dict)):
                raise ValueError("Expected distinct item IDs, named operations and JSON objects")
            seen.add(item.item_id)
            identity = digest([item.item_id, item.name, item.payload])
            if self.policy == "keyed":
                plan.append(Operation(self.execution, len(plan), "request-key", identity))
            plan.append(Operation(self.execution, len(plan), item.name, identity))
        return plan

    def run(self, items: list[Item], *, failpoint: str | None = None,
            crash_item: int = 0, reject_attempts: int = 0) -> Outcome:
        if failpoint is not None and (failpoint not in FAILPOINTS
                                       or not 0 <= crash_item < len(items)):
            raise ValueError("Invalid failpoint or crash item")
        if type(reject_attempts) is not int or reject_attempts < 0:
            raise ValueError("Invalid rejection count")
        plan = self._plan(items)
        self.journal.check_plan(plan)
        ops = iter(plan)
        receipts = []
        hits = 0
        for position, item in enumerate(items):
            key = None
            if self.policy == "keyed":
                key_op = next(ops)
                last = self.journal.latest.get(key_op.position)
                if last:
                    if last.kind != "DONE":
                        raise ValueError("Incomplete key checkpoint")
                    key = last.value
                    hits += 1
                else:
                    nonce = self.id_source(self.execution, item.item_id)
                    key = canonical([self.execution, item.item_id, nonce])
                    self.journal.record(Event(key_op, 1, "START"),
                                        Event(key_op, 1, "DONE", key))
            op = next(ops)
            last = self.journal.latest.get(op.position)
            if last and last.kind == "DONE":
                receipts.append(last.value)
                hits += 1
                continue
            point = failpoint if position == crash_item else None
            result = self._dispatch(op, item, key, last, point, reject_attempts)
            if result.kind != "DONE":
                return Outcome(tuple(receipts), hits, result.kind)
            receipts.append(result.value)
        return Outcome(tuple(receipts), hits, "DONE")

    def _dispatch(self, op, item, key, last, point, reject_attempts) -> Event:
        log = self.journal
        if last and last.kind == "START" and self.policy == "suppress":
            last = Event(op, last.attempt, "INTERRUPTED")
            log.record(last)
        while True:
            if last and last.kind == "START":
                # Repeating an incomplete call does not spend a fresh attempt.
                attempt = last.attempt
            else:
                if last and last.attempt >= self.max_attempts:
                    return last
                attempt = last.attempt + 1 if last else 1
                if point == "before-start-ack":
                    # An asynchronous START can still be in flight at dispatch.
                    if self.policy != "suppress":
                        self.index.append(self.execution, item.item_id, item.payload, key)
                    raise Crash(point)
                log.record(Event(op, attempt, "START"))
                if point == "after-start":
                    raise Crash(point)
            try:
                value = self.index.append(self.execution, item.item_id, item.payload,
                                          key, reject=attempt <= reject_attempts)
            except Rejected:
                last = Event(op, attempt, "FAILED")
                log.record(last)
                continue
            if point == "after-effect":
                raise Crash(point)
            completed = Event(op, attempt, "DONE", value)
            log.record(completed)
            if point == "after-done":
                raise Crash(point)
            return completed
