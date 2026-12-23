import tempfile
import unittest
from pathlib import Path

from b_scope_controls import scope_counts
from exercises import save, sha


class TestScopeControls(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.attempt = self.root / "example-1-test"
        self.turn = self.attempt / "turn-1"
        self.files = self.turn / "files"
        self.files.mkdir(parents=True)
        save(self.attempt / "initial.json", {"lib/a.py": {}})
        save(self.attempt / "result.json", {})
        self.row = {
            "task": "example",
            "client": "test",
            "repetition": 1,
            "turn": 1,
            "result_sha256": sha(self.attempt / "result.json"),
            "verification": {"violation": "outside"},
        }

    def delta(self, key, body):
        p = self.files / key
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(body)
        f = self.turn / "delta.json"
        save(f, {key: {"sha256": sha(p)}})
        self.row["delta_sha256"] = sha(f)
        return p

    def test_confirmed_cache_and_unrecognized_file_are_distinct(self):
        for key, body, category in (
            (
                "lib/__pycache__/a.cpython-314.pyc",
                bytes.fromhex("cb0d0d0a"),
                "bytecode",
            ),
            (
                "lib/__pycache__/secret.cpython-314.pyc",
                bytes.fromhex("cb0d0d0a"),
                "unclassified",
            ),
            ("lib/__pycache__/a.cpython-314.pyc", b"bad", "unclassified"),
            ("other", b"answer", "unclassified"),
        ):
            self.delta(key, body)
            self.assertEqual(
                scope_counts(self.root, [self.row]), {"attempts": 1, category: 1}
            )

    def test_rejects_changed_files_and_inconsistent_verdicts(self):
        path = self.delta("src/valid.py", b"")
        with self.assertRaises(ValueError):
            scope_counts(self.root, [self.row])
        self.row["verification"] = {}
        self.assertEqual(scope_counts(self.root, [self.row]), {})
        path.write_bytes(b"changed")
        with self.assertRaises(ValueError):
            scope_counts(self.root, [self.row])
        self.row["turn"] = 2
        with self.assertRaises(ValueError):
            scope_counts(self.root, [self.row])
