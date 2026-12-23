import importlib.util
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

import submitted_tests
from exercises import save, sha
from extended_review import bound_checks, verify_turn
from extended_review import test_outcomes as outcomes
from rust_checks import EXPECTED


class ExtendedEvidence(unittest.TestCase):
    def test_omitted_list_check_cannot_count_even_with_all_original_tests(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "cargo.log"
            log.write_text(
                "\n".join(f"test {name} ... ok" for name in sorted(EXPECTED))
                + f"\ntest result: ok. {len(EXPECTED)} passed; 0 failed;"
            )
            evidence = {
                "task": "D19",
                "turn": 3,
                "delta": "abc",
                "logs": {"cargo.log": sha(log)},
                "list_checks": [True] * 9,
                "missing": [],
                "exit": 0,
                "passed": len(EXPECTED),
                "verified": True,
            }
            save(directory / "checks.json", evidence)
            receipt = sha(directory / "checks.json")
            self.assertTrue(
                verify_turn(
                    "D19", 3, bound_checks(directory, receipt, "D19", "abc"), directory
                )
            )
            for changed in (
                {"list_checks": [True] * 8},
                {"list_checks": [True] * 8 + [False]},
                {"passed": 0},
            ):
                with self.assertRaises(ValueError):
                    verify_turn("D19", 3, {**evidence, **changed}, directory)
            log.write_text("")
            with self.assertRaises(ValueError):
                bound_checks(directory, receipt, "D19", "abc")

    def test_missing_cli_target_and_empty_passing_test_log_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            turn = root / "turn-1"
            turn.mkdir()
            save(turn / "delta.json", {})
            save(root / "result.json", {})
            folder = root / "key"
            folder.mkdir()
            log = folder / "provider.log"
            log.write_text("test result: ok. 0 passed; 0 failed; 0 ignored;")
            checks = {
                "provider": {
                    "exit": 0,
                    "log": sha(log),
                    "complete": True,
                    "passed_names": [],
                }
            }

            def run():
                p = folder / "tests.json"
                save(
                    p,
                    {
                        "delta": "key",
                        "result": sha(root / "result.json"),
                        "tests": checks,
                        "driver": sha(Path(submitted_tests.__file__)),
                    },
                )
                return outcomes(root, "key", root, "D18", {"key": sha(p)})

            with self.assertRaises(ValueError):
                run()
            checks["provider"]["complete"] = False
            self.assertFalse(run()["results"]["provider"]["complete"])
            save(turn / "delta.json", {"apps/orchestral-cli/tests/example.rs": {}})
            with self.assertRaises(ValueError):
                run()
