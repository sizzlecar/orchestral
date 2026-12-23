import unittest

from a_request_mix import (
    followup,
    launch_windows,
    notice_history,
    partition,
    quote,
    totals,
)
from action_trace import Action


class RequestMixTest(unittest.TestCase):
    def setUp(self):
        self.model = "gpt-6-luna"
        self.actions = []
        self.records = []
        for i, name in enumerate(
            ["exec_command", "file_edit", "file_read", "write_stdin", ""]
        ):
            usage = {
                "input_tokens": 10 + i,
                "output_tokens": 5,
                "input_tokens_details": {"cached_tokens": 3, "cache_write_tokens": 1},
                "output_tokens_details": {"reasoning_tokens": 2},
            }
            self.records.append(
                {
                    "calls": [name] if name else [],
                    "model": self.model,
                    "reserved_usd": 1,
                    "usage": usage,
                    "estimated_usd": quote(self.model, usage),
                }
            )
            if name:
                self.actions.append(Action(name, {}, i, i))
        self.expected = {
            "meter": {
                "requests": 5,
                "uncached": 45,
                "cached": 15,
                "cache_write": 5,
                "output": 25,
                "reasoning": 10,
            },
            "usd": {"total": sum(row["estimated_usd"] for row in self.records)},
            "automatic_passes": 1,
        }

    def test_input_category_lags_the_charged_response(self):
        mix = partition(self.records, self.actions, self.model)
        report = totals([mix], self.expected)
        by = report["by_previous_response"]
        self.assertEqual(by["first"]["uncached"], 7)
        self.assertEqual(by["before_edit_shell"]["uncached"], 8)
        self.assertEqual(by["after_edit_read"]["uncached"], 10)
        self.assertEqual(by["poll_only"]["uncached"], 11)
        self.assertEqual(report["by_response"]["poll_only"]["uncached"], 10)
        self.assertEqual(report["by_response"]["without_tools"]["uncached"], 11)

    def test_rejects_repricing_drift_and_missing_turns(self):
        mix = partition(self.records, self.actions, self.model)
        with self.assertRaises(ValueError):
            totals([mix, mix], self.expected)
        self.records[-1]["estimated_usd"] = 0
        with self.assertRaises(ValueError):
            partition(self.records, self.actions, self.model)

    def test_prior_launch_excludes_commands_in_the_same_response(self):
        batch = [
            Action(
                "exec_command",
                {"cmd": cmd, "yield_time_ms": 1000},
                1,
                1,
                {"stdout": "", "exit_code": 0},
                False,
            )
            for cmd in ("pwd", "cargo test -p demo")
        ]
        counts = launch_windows(
            [{"reserved_usd": 1, "calls": ["exec_command"] * 2}], batch
        )
        self.assertEqual(counts["earlier_one_second"], 0)
        self.assertEqual(counts["no_earlier_command"], 1)
        self.assertEqual(counts["test_yield_1000"], 1)

    def test_earlier_named_pass_is_scoped_to_one_process(self):
        def start(sid, stdout):
            result = {"session_id": sid, "alive": True, "stdout": stdout}
            return Action("exec_command", {}, 0, 0, result, False)

        def tail(sid):
            result = {"exit_code": 0, "test_notice": "zero tests"}
            return Action("write_stdin", {"session_id": sid}, 2, 2, result, False)

        first = start(
            7, "test check ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"
        )
        empty = start(7, "")
        empty.tool = "write_stdin"
        empty.args = {"session_id": 7}
        actions = [first, start(3, ""), empty, tail(3), tail(7)]
        self.assertEqual(notice_history(actions[:-1])["prior_named_pass"], 0)
        self.assertEqual(notice_history(actions)["prior_named_pass"], 1)
        self.assertEqual(notice_history(actions)["on_poll"], 2)
        first.result["truncated"] = True
        self.assertEqual(notice_history(actions)["prior_named_pass"], 0)
        self.assertEqual(notice_history(actions)["prior_incomplete"], 1)

    def test_retest_must_follow_exit_and_multiple_commands_count_once(self):
        events = [
            ["exec_command"],
            ["write_stdin", "exec_command"],
            ["exec_command", "exec_command"],
        ]
        rows = [
            {"calls": calls, "reserved_usd": 1, "estimated_usd": 0.02}
            for calls in events
        ]
        actions = [
            Action(
                "exec_command",
                {"cmd": "cargo test -p lib"},
                0,
                0,
                {"session_id": 5, "alive": True, "stdout": ""},
                False,
            ),
            Action(
                "write_stdin",
                {"session_id": 5},
                1,
                1,
                {"exit_code": 101, "stdout": "Permission denied"},
                False,
            ),
            *[
                Action(
                    "exec_command",
                    {"cmd": "cargo test -p lib --lib"},
                    i,
                    i,
                    {"exit_code": 0, "stdout": ""},
                    False,
                )
                for i in (1, 2, 2)
            ],
        ]
        self.assertFalse(followup(rows[:2], actions[:3], {"lib"})["with_later_test"])
        result = followup(rows, actions, {"lib"})
        self.assertEqual(result["later_test_proposals"], 1)
        self.assertEqual(result["later_test_proposal_usd"], 0.02)
        self.assertEqual(result["permission_text_and_later_test"], 1)
        self.assertFalse(followup(rows, actions, {"other"}))
