import unittest

from action_trace import Action, Execution
from suite_visibility import earlier_passes, pages

EARLY = """running 2 tests
test module::first ... ok
test skipped ... ignored, local only

test result: ok. 1 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.05s
"""
LATE = """running 2 tests
test module::second ... ok
test broken ... FAILED

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.11s
"""


class SuiteVisibilityTests(unittest.TestCase):
    def test_only_earlier_complete_suite(self):
        self.assertEqual(earlier_passes(EARLY + LATE), {"module::first"})
        for text in (
            EARLY,
            LATE,
            LATE + EARLY,
            EARLY + LATE + LATE,
            EARLY.replace("skipped", "module::first") + LATE,
            EARLY.replace("0 failed", "1 failed") + LATE,
            EARLY.replace("2 tests", "3 tests") + LATE,
            EARLY + LATE.replace("1 failed", "0 failed"),
            EARLY + LATE.replace("test broken ... FAILED", ""),
            EARLY + LATE[:-5],
        ):
            with self.subTest(text=text):
                self.assertFalse(earlier_passes(text))

    def test_archive_does_not_count_as_a_page(self):
        command = Execution("cargo test", 2, 2, 101, EARLY + LATE)
        raw = Action(
            "exec_command",
            {"cmd": "cargo test"},
            2,
            2,
            {
                "kind": "artifact",
                "artifact": {"artifact_ref": "ref"},
                "summary": "failed",
            },
            False,
        )
        full = Action(
            raw.tool,
            raw.args,
            2,
            2,
            {"exit_code": 101, "stdout": command.stdout},
            False,
        )

        def check(*entries):
            return pages([raw, *entries], [full, *entries], command, {"module::first"})

        def page(at, ref):
            return Action(
                "artifact_read",
                {"artifact_ref": ref},
                at,
                at,
                {"artifact_ref": ref, "content": EARLY},
                False,
            )

        result = check(page(2, "ref"), page(3, "other"))
        self.assertEqual(
            result,
            {
                "archived": True,
                "inline_names": False,
                "reads": 0,
                "page_names": False,
                "summary_names": False,
            },
        )
        self.assertTrue(check(page(3, "ref"))["page_names"])
        with self.assertRaises(ValueError):
            pages([raw], [], command, {"module::first"})

    def test_split_output_does_not_include_concurrent_command(self):
        start = Action(
            "exec_command",
            {"cmd": "cargo test"},
            1,
            1,
            {"alive": True, "session_id": 7, "stdout": EARLY},
            False,
        )
        other = Action(
            "exec_command",
            {"cmd": "other"},
            1,
            1,
            {"stdout": LATE, "exit_code": 101},
            False,
        )
        end = Action(
            "write_stdin",
            {"session_id": 7},
            2,
            2,
            {"stdout": LATE, "exit_code": 101},
            False,
        )
        ref = Action(
            end.tool,
            end.args,
            2,
            2,
            {
                "kind": "artifact",
                "artifact": {"artifact_ref": "poll"},
                "summary": "failed",
            },
            False,
        )
        command = Execution("cargo test", 1, 2, 101, EARLY + LATE)
        result = pages(
            [start, other, ref], [start, other, end], command, {"module::first"}
        )
        self.assertTrue(result["archived"])
        self.assertTrue(result["inline_names"])
        self.assertFalse(result["summary_names"])
        self.assertFalse(
            pages(
                [start, other, ref], [start, other, end], command, {"module::second"}
            )["inline_names"]
        )
