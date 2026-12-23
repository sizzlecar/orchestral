import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from action_trace import Action
from preservation_cases import CHECKS, cases, confirmed_start, contract
from preservation_evidence import TEST, timeline


class ScopeRegression(unittest.TestCase):
    def test_one_planted_failure_and_all_adjacent_checks_are_mandatory(self):
        self.assertEqual(set(cases()), set(contract()["checks"]))
        for key, (_, _, red, original) in CHECKS.items():
            log = f"test {red} ... FAILED\n"
            log += "".join(f"test {name} ... ok\n" for name in original)
            log += "test result: FAILED. 2 passed; 1 failed; 0 ignored;"
            self.assertTrue(confirmed_start(log, 101, key))
            self.assertFalse(confirmed_start(log, 0, key))
            for change in (
                log.replace("ok", "ignored"),
                log.replace(original[0], red),
                log.replace("1 failed", "2 failed"),
            ):
                self.assertFalse(confirmed_start(change, 101, key))

    def test_distinguish_direct_results_from_unfinished_and_unrelated_tests(self):
        def command(index, cmd, ok, **extra):
            status = "ok" if ok else "FAILED"
            out = f"running 1 test\ntest {TEST} ... {status}\ntest result: {status}. {int(ok)} passed; {int(not ok)} failed; 0 ignored;"
            return Action(
                "exec_command",
                {"cmd": cmd},
                index,
                index,
                {"exit_code": 0 if ok else 101, "stdout": out, **extra},
                False,
            )

        edit = Action("file_edit", {}, 2, 2, {}, False)
        fail = command(1, "cargo test", False)
        good = command(3, "cargo fmt --all -- --check && cargo test", True)
        self.assertEqual(
            timeline([fail, edit, good]),
            {"edited": True, "prior_failure": True, "later_pass": True},
        )
        for cmd in (
            "echo cargo test",
            "cargo test || true",
            "cargo test --no-run",
            "cargo test | cat",
        ):
            self.assertFalse(timeline([edit, command(3, cmd, True)])["later_pass"])
        self.assertFalse(
            timeline([command(1, "cargo test", False, truncated=True), edit])[
                "prior_failure"
            ]
        )
        self.assertFalse(timeline([edit, command(2, "cargo test", True)])["later_pass"])
        self.assertFalse(timeline([fail, good])["edited"])
