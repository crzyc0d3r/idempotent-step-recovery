import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from stepguard.index import Index, KeyConflict
from stepguard.storage import canonical, digest


class IndexTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "index.json"
        self.service = Index(self.path)

    def test_repeat_key_after_restart_returns_original_receipt(self):
        a = self.service.append("x", "book", {"z": "café", "a": 2}, "k")
        b = Index(self.path).append("x", "book", {"a": 2, "z": "café"}, "k")
        self.assertEqual("entry-0001", a)
        self.assertEqual(a, b)
        self.assertEqual(self.service.metrics(), dict(calls=2, unique_effects=1, duplicates=0))
        self.assertEqual(canonical({"z": "café", "a": 2}), '{"a":2,"z":"café"}')

    def test_same_key_with_other_content_or_owner_is_rejected(self):
        self.service.append("x", "book", {"z": 42}, "k")
        for args in [("x", "book", {"z": 43}), ("x", "other", {"z": 42}),
                     ("other", "book", {"z": 42})]:
            with self.assertRaises(KeyConflict):
                self.service.append(*args, key="k")
        self.assertEqual(self.service.metrics(), dict(calls=4, unique_effects=1, duplicates=0))
        self.assertEqual(self.service.snapshot()["entries"][0]["payload"], {"z": 42})

    def test_nonfinite_values_never_reach_disk(self):
        for v in [float("nan"), float("inf"), float("-inf")]:
            with self.assertRaises(ValueError):
                self.service.append("x", "book", {"v": v})
        self.assertFalse(self.path.exists())

    def test_unkeyed_duplicates_are_distinct_from_other_items(self):
        for item in ("a", "b", "a"):
            self.service.append("x", item, {})
        self.assertEqual(self.service.metrics(), dict(calls=3, unique_effects=2, duplicates=1))

    def test_failed_replace_retains_prior_commit(self):
        self.service.append("x", "first", {})
        before = self.path.read_bytes()
        with patch("stepguard.storage.os.replace", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.service.append("x", "second", {})
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(list(self.path.parent.glob("*.tmp")), [])
        self.assertNotEqual(digest("1"), digest(1))
