import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock

from stepguard.journal import Divergence
from stepguard.runner import Crash, Item, Runner
from stepguard.scenarios import compare


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.items = [Item("a", {"title": "A"}), Item("b", {"title": "B"})]

    def test_missing_completion(self):
        naive, keyed, suppressed = compare()
        self.assertEqual([r["calls"] for r in (naive, keyed, suppressed)], [2, 2, 1])
        self.assertEqual([r["duplicates"] for r in (naive, keyed, suppressed)], [1, 0, 0])
        self.assertEqual(naive["receipts"], ["entry-0002"])
        self.assertEqual(keyed["receipts"], ["entry-0001"])
        self.assertEqual(suppressed["unresolved"], 1)
        self.assertEqual(suppressed["receipts"], [])
        self.assertEqual(suppressed["history"], ["append/1/START", "append/1/INTERRUPTED"])

    def test_crash_before_dispatch(self):
        naive, keyed, suppressed = compare("after-start")
        self.assertEqual([r["calls"] for r in (naive, keyed, suppressed)], [1, 1, 0])
        self.assertEqual(keyed["unique_effects"], 1)
        self.assertEqual(suppressed["unresolved"], 1)
        self.assertEqual(suppressed["unique_effects"], 0)

    def test_dispatch_before_start_is_durable(self):
        naive, keyed, suppressed = compare("before-start-ack")
        self.assertEqual([r["duplicates"] for r in (naive, keyed, suppressed)], [1, 0, 0])
        self.assertEqual([r["calls"] for r in (naive, keyed, suppressed)], [2, 2, 1])
        self.assertEqual(suppressed["status"], "DONE")
        with self.assertRaises(Crash):
            Runner(self.root, "keyed").run(self.items, failpoint="before-start-ack")
        restarted = Runner(self.root, "keyed")
        self.assertEqual([e.op.name for e in restarted.journal.events],
                         ["request-key", "request-key"])
        self.assertEqual(restarted.index.metrics()["calls"], 1)

    def test_explicit_retry_after_interruption_can_duplicate(self):
        row = compare("after-effect", 2)[2]
        self.assertEqual(row["duplicates"], 1)
        self.assertEqual(row["history"], ["append/1/START", "append/1/INTERRUPTED",
                                         "append/2/START", "append/2/DONE"])
        self.assertEqual(row["receipts"], ["entry-0002"])

    def test_interruption_stops_later_items_and_remains_unresolved(self):
        with self.assertRaises(Crash):
            Runner(self.root, "suppress").run(self.items, failpoint="after-start")
        for _ in range(2):
            runner = Runner(self.root, "suppress")
            self.assertEqual(runner.run(self.items).status, "INTERRUPTED")
            self.assertEqual(runner.index.metrics()["calls"], 0)
            self.assertEqual(len(runner.journal.events), 2)

    def test_keyed_replay_reuses_ids_for_two_distinct_items(self):
        new_id = Mock(side_effect=["nonce-1", "nonce-2"])
        with self.assertRaises(Crash):
            Runner(self.root, "keyed", id_source=new_id).run(
                self.items, failpoint="after-effect", crash_item=1)
        replay = Runner(self.root, "keyed", id_source=new_id)
        result = replay.run(self.items)
        self.assertEqual(new_id.call_count, 2)
        self.assertEqual(result.receipts, ("entry-0001", "entry-0002"))
        self.assertEqual(result.cache_hits, 3)
        self.assertEqual(replay.index.metrics(), dict(calls=3, unique_effects=2, duplicates=0))
        keys = [json.loads(e["key"]) for e in replay.index.snapshot()["entries"]]
        self.assertEqual(keys, [["run-1", "a", "nonce-1"], ["run-1", "b", "nonce-2"]])

    def test_after_done_two_fresh_processes_use_only_recorded_results(self):
        with self.assertRaises(Crash):
            Runner(self.root, "keyed").run(self.items, failpoint="after-done", crash_item=1)
        code = """
from pathlib import Path
import sys
from stepguard.runner import Runner, Item
def forbidden(*args):
    raise AssertionError('Unexpected allocation')
r = Runner(Path(sys.argv[1]), 'keyed', id_source=forbidden)
result = r.run([Item('a', {'title': 'A'}), Item('b', {'title': 'B'})])
print(result.cache_hits, *result.receipts, r.index.metrics()['calls'])
"""
        for _ in range(2):
            output = subprocess.check_output(
                [sys.executable, "-B", "-c", code, str(self.root)],
                text=True, cwd=Path(__file__).resolve().parents[1], timeout=15)
            self.assertEqual(output.strip(), "4 entry-0001 entry-0002 2")

    def test_explicit_failure_cap_includes_first_attempt(self):
        for cap in (1, 2, 3):
            r = Runner(self.root / str(cap), "keyed", max_attempts=cap)
            self.assertEqual(r.run(self.items[:1], reject_attempts=3).status, "FAILED")
            self.assertEqual(r.index.metrics()["calls"], cap)
            self.assertEqual(r.index.metrics()["unique_effects"], 0)
            self.assertEqual(r.run(self.items[:1]).status, "FAILED")
            self.assertEqual(r.index.metrics()["calls"], cap)

    def test_explicit_failure_followed_by_success(self):
        r = Runner(self.root, "keyed", max_attempts=3)
        self.assertEqual(r.run(self.items[:1], reject_attempts=2).status, "DONE")
        self.assertEqual(r.index.metrics(), dict(calls=3, unique_effects=1, duplicates=0))
        self.assertEqual([e.attempt for e in r.journal.events if e.kind == "FAILED"], [1, 2])

    def test_plan_drift_never_writes(self):
        Runner(self.root, "keyed").run(self.items)
        def files():
            return {p.name: p.read_bytes() for p in self.root.iterdir()}
        before = files()
        for plan in (self.items[:1], self.items[::-1],
                     [self.items[0], Item("b", {"title": "edited"})],
                     [self.items[0], Item("b", {"title": "B"}, "publish")]):
            with self.assertRaises(Divergence):
                Runner(self.root, "keyed").run(plan)
        with self.assertRaises(Divergence):
            Runner(self.root, "keyed", execution="other").run(self.items)
        with self.assertRaises(Divergence):
            Runner(self.root, "naive")
        self.assertEqual(files(), before)

    def test_corrupt_event_sequences_are_rejected_on_open(self):
        Runner(self.root, "naive").run(self.items)
        path = self.root / "workflow.json"
        original = path.read_text(encoding="utf-8")
        for field, value in [("kind", "START"), ("attempt", 3), ("value", None)]:
            payload = json.loads(original)
            payload["events"][1][field] = value
            path.write_text(json.dumps(payload), encoding="utf-8")
            with self.assertRaises(ValueError):
                Runner(self.root, "naive")

    def test_invalid_inputs_fail_before_dispatch(self):
        with self.assertRaises(ValueError):
            Runner(self.root, "suppress", max_attempts=0)
        with self.assertRaises(ValueError):
            Runner(self.root, "keyed").run(self.items * 2)
        with self.assertRaises(ValueError):
            Runner(self.root, "naive").run(self.items, failpoint="invalid")
        self.assertFalse(any(self.root.iterdir()))
