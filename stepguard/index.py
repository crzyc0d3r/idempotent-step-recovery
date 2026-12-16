"""An independently committed local document index."""
from pathlib import Path

from .storage import commit, digest, read


class KeyConflict(ValueError):
    """A previously accepted key was reused for different content."""


class Rejected(Exception):
    """The service explicitly declined this call before applying the effect."""


class Index:
    def __init__(self, path: Path):
        self.path = path

    def snapshot(self) -> dict:
        return read(self.path, {"calls": 0, "entries": []})

    def append(self, execution: str, item: str, payload: dict,
               key: str | None = None, *, reject: bool = False) -> str:
        fingerprint = digest([execution, item, payload])
        state = self.snapshot()
        state["calls"] += 1
        if key is not None:
            if not isinstance(key, str) or not key:
                raise ValueError("Invalid key")
            for row in state["entries"]:
                if row["key"] == key:
                    commit(self.path, state)
                    if row["digest"] != fingerprint:
                        raise KeyConflict("Key reused with a changed payload or identity")
                    return row["receipt"]
        if reject:
            commit(self.path, state)
            raise Rejected("Write declined")
        receipt = f"entry-{len(state['entries']) + 1:04d}"
        state["entries"].append({"execution": execution, "item": item,
                                 "payload": payload, "key": key,
                                 "digest": fingerprint, "receipt": receipt})
        # Receipt and index entry are committed in the same file replacement.
        commit(self.path, state)
        return receipt

    def metrics(self) -> dict:
        state = self.snapshot()
        entries = state["entries"]
        unique = len({(e["execution"], e["item"]) for e in entries})
        return {"calls": state["calls"], "unique_effects": unique,
                "duplicates": len(entries) - unique}
