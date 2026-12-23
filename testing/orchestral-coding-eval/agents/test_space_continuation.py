import importlib.util
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from space_continuation import partition, reconcile_prefix


class SpaceContinuation(unittest.TestCase):
    def test_preserve_completed_earlier_groups_and_other_workers(self):
        order = [
            [name, n, arm]
            for n in (1, 2)
            for name in "ab"
            for arm in ("pi", "orch", "opencode")
        ]
        lanes = [[0, 1, 2, 6, 7, 8], [3, 4, 5, 9, 10, 11]]
        issued = set(range(11)) - {8}
        completed = issued - {7}
        self.assertEqual(
            partition(order, lanes, issued, completed, 3),
            (7, [6, 7, 8], completed - {6}, [6, 7, 8, 11]),
        )
        for bad in (issued, completed - {6}, completed - {5} | {7}):
            with self.assertRaises(ValueError):
                partition(order, lanes, issued, bad, 3)

    def test_development_restarts_whole_group_even_when_first_arm_was_interrupted(self):
        order = [
            [name, 1, arm]
            for name in ("a", "b")
            for arm in ("baseline", "pi", "orch", "opencode")
        ]
        self.assertEqual(
            partition(order, [list(range(8))], set(range(5)), set(range(4)), 4)[3],
            [4, 5, 6, 7],
        )
        order[-1][2] = "orch"
        with self.assertRaises(ValueError):
            partition(order, [list(range(8))], set(range(5)), set(range(4)), 4)

    def test_voided_attempt_must_have_complete_meter_evidence(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)
            (path / "meter").mkdir()
            (path / "meter/turn-1.starts").write_text('{"index":1,"id":"a"}\n')
            (path / "meter/turn-1.jsonl").touch()
            with self.assertRaises(ValueError):
                reconcile_prefix([path], {0}, set(), path / "ledger.jsonl", 1)
