import json
import unittest

from action_trace import Action, Execution
from caller_rotation import reported_times, timeline
from revision_choice import CORE, TARGET, classify
from test_verification_rounds import TEXT, command, step


class LastEdit(unittest.TestCase):
    def test_only_record_clocks_that_are_actually_reported(self):
        c = Execution("cargo test", 1, stdout="finished in 92.10s\n")
        self.assertEqual(reported_times(c), {"rust_test_s": [], "cargo_build_s": []})
        c.stdout += (
            "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; "
            "0 filtered out; finished in 0.00s\n"
        )
        c.stderr = "    Finished `test` profile [unoptimized] target(s) in 2.52s\n"
        self.assertEqual(
            reported_times(c), {"rust_test_s": ["0.00"], "cargo_build_s": ["2.52"]}
        )

    def test_started_before_an_edit_is_stale_even_if_completed_later(self):
        actions = [
            Action(
                "exec_command",
                {"cmd": "cargo test -p demo"},
                1,
                1,
                {"alive": True, "session_id": 42, "stdout": ""},
                False,
            ),
            Action("file_edit", {}, 2, 2, {}, False),
            Action(
                "write_stdin",
                {"session_id": 42},
                3,
                3,
                {"exit_code": 0, "stdout": TEXT},
                False,
            ),
            command(4),
        ]
        rows = [step(a.tool) for a in actions]
        prior, fresh = timeline(actions, rows, "check")["passed_test_commands"]
        self.assertEqual((prior["start"], prior["end"]), (1, 3))
        self.assertTrue(prior["target"])
        self.assertFalse(prior["after_last_edit"])
        self.assertTrue(fresh["after_last_edit"])

    def test_concurrent_failed_and_truncated_are_not_proof(self):
        actions = [
            Action("file_edit", {}, 1, 1, {}, False),
            command(1),
            command(2, exit_code=1),
            command(3, truncated=True),
        ]
        rows = [
            step("file_edit", "exec_command"),
            step("exec_command"),
            step("exec_command"),
        ]
        (item,) = timeline(actions, rows, "check")["passed_test_commands"]
        self.assertFalse(item["after_last_edit"])


def call(cmd, **overrides):
    return {
        "type": "function_call",
        "name": "exec_command",
        "arguments": json.dumps({"cmd": cmd, **overrides}),
    }


def choice(*items, status="completed"):
    return classify({"output": items, "status": status})[0]


class Choice(unittest.TestCase):
    def test_exact_suite_pair_only(self):
        self.assertEqual(choice(call(TARGET), call(CORE)), "both")
        self.assertEqual(choice(call(CORE + " && " + TARGET)), "both")
        self.assertEqual(choice(call(TARGET)), "target")
        for items in [
            [call(TARGET), call(TARGET)],
            [call(TARGET), call(CORE, workdir="/else")],
            [call(TARGET + " ; " + CORE)],
            [call(TARGET + " && " + CORE + " --no-run")],
            [call(TARGET), call(CORE), {"type": "function_call", "name": "file_edit"}],
            [{"type": "function_call", "name": "exec_command", "arguments": "["}],
        ]:
            self.assertEqual(choice(*items), "other")

    def test_controls_require_a_real_answer_without_calls(self):
        text = {"type": "message", "content": [{"type": "output_text", "text": "done"}]}
        self.assertEqual(choice(text), "answer")
        self.assertEqual(choice(text, call(TARGET)), "target")
        self.assertEqual(choice(text, status="incomplete"), "incomplete")
        self.assertEqual(choice({"type": "reasoning"}), "other")
