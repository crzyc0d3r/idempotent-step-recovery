"""Reopen both stores after the simulated interruption."""
from pathlib import Path
from tempfile import TemporaryDirectory

from .runner import Crash, Item, POLICIES, Runner


def compare(failpoint="after-effect", max_attempts=1):
    rows = []
    documents = [Item("guide", {"title": "Orchard field guide", "edition": 2})]
    for policy in POLICIES:
        with TemporaryDirectory() as folder:
            def fresh():
                return Runner(Path(folder), policy, max_attempts=max_attempts)

            try:
                fresh().run(documents, failpoint=failpoint)
            except Crash:
                pass
            else:
                raise RuntimeError("Requested interruption was never reached")
            recovered = fresh()
            result = recovered.run(documents)
            rows.append({
                "policy": policy,
                **recovered.index.metrics(),
                "cache_hits": result.cache_hits,
                "unresolved": int(result.status == "INTERRUPTED"),
                "receipts": list(result.receipts),
                "status": result.status,
                "history": [f"{e.op.name}/{e.attempt}/{e.kind}"
                            for e in recovered.journal.events],
            })
    return rows
