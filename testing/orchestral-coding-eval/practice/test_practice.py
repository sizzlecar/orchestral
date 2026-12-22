"""Offline controls for the public task generator and behavioral probes."""

import tempfile
import unittest
from pathlib import Path

from check import FIXTURES, PROBES
from practice import TASKS, prepare, prompt


class PracticeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "exercise"

    def test_no_future_turns_or_evaluator_in_prompt(self):
        task = TASKS["D19"]
        first = prompt(task, 1)
        self.assertNotIn("--task", first)
        self.assertIn("--task", prompt(task, 2))
        self.assertFalse(any(item in first for item in task["criteria"]))
        for turn in [0, -1, 4]:
            with self.assertRaises(ValueError):
                prompt(task, turn)

    def test_prepare_is_fresh_and_never_overwrites_work(self):
        prepare(TASKS["D11"], self.root)
        (self.root / "workload.py").write_text("keep me")
        with self.assertRaises(FileExistsError):
            prepare(TASKS["D11"], self.root)
        self.assertEqual((self.root / "workload.py").read_text(), "keep me")

    def test_greenfield_rejects_fake_success(self):
        self.root.mkdir()
        (self.root / "queue_cli.py").write_text("print('added')")
        (self.root / "server.py").write_text("print(0)")
        for task in ["D05", "D06"]:
            with self.subTest(task=task), self.assertRaises(ValueError):
                PROBES[task](self.root)

    def test_performance_cannot_trade_correctness_for_speed(self):
        self.root.mkdir()
        (self.root / "workload.py").write_text("def run(*args): return []")
        for task in ["D11", "D12"]:
            with (
                self.subTest(task=task),
                self.assertRaisesRegex(ValueError, "mismatch"),
            ):
                PROBES[task](self.root)

    def test_mutations_require_discriminating_assertions(self):
        self.root.mkdir()
        examples = {
            "D15": (
                "page",
                [
                    "self.assertEqual(run([1,2,3],0,1), ([2],1))",
                    "self.assertEqual(run([1,2,3],0,2), ([2,3],None))",
                ],
            ),
            "D16": (
                "duration",
                [
                    "self.assertEqual(run([(1,9),(3,4),(6,7)]), 8)",
                    "self.assertEqual(run([(4,6),(-2,0)]), 4)",
                ],
            ),
        }
        tests = self.root / "test_workload.py"
        header = "import unittest\nfrom workload import run\nclass Test(unittest.TestCase):\n    def test_run(self):\n        "
        for task, (fixture, assertions) in examples.items():
            source = (FIXTURES / f"{fixture}.py").read_bytes()
            (self.root / "workload.py").write_bytes(source)
            for bad in [
                "",
                header + "pass",
                header + "raise TypeError",
                header + "self.fail()",
            ]:
                tests.write_text(bad)
                with self.subTest(task=task, bad=bad), self.assertRaises(ValueError):
                    PROBES[task](self.root)
            tests.write_text(header + "\n        ".join(assertions))
            PROBES[task](self.root)


if __name__ == "__main__":
    unittest.main()
