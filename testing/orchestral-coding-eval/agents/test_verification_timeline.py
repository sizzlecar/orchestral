import unittest

from action_trace import Action
from verification_timeline import CLIENTS, measure, summarize

CHECKS = [{"package": "demo", "fail_to_pass": ["fix"], "pass_to_pass": ["guard"]}]


def response(start, *calls):
    return {
        "reserved_usd": 0.01,
        "calls": list(calls),
        "delivered": not calls,
        "timing_ns": {"upstream": start, "eof": start + 4},
    }


def command(i, code=0, suffix=""):
    out = "running 2 tests\ntest fix ... ok\ntest guard ... ok\ntest result: ok. 2 passed; 0 failed; 0 ignored\n"
    return Action(
        "exec_command",
        {"cmd": "cargo test -p demo" + suffix},
        i,
        i,
        {"exit_code": code, "stdout": out},
        False,
    )


class VerificationTimeline(unittest.TestCase):
    def setUp(self):
        self.edit = Action("file_edit", {}, 1, 1, {}, False)

    def test_retry_counts_until_both_pass_and_separates_review(self):
        records = [
            response(1, "file_edit"),
            response(11, "exec_command"),
            response(21, "exec_command"),
            response(41, "file_read"),
            response(60),
        ]
        actions = [
            self.edit,
            command(2, 101),
            command(3, suffix=" --lib"),
            Action("file_read", {}, 4, 4, {}, False),
        ]
        self.assertEqual(
            measure(records, actions, CHECKS),
            {
                "through_edit_ns": 4,
                "to_checks_ns": 36,
                "after_checks_ns": 19,
                "reply_ns": 4,
                "test_commands": 2,
                "package_commands": 1,
                "package_nonzero": 1,
                "extra_requests": 1,
                "immediate_reply": 0,
            },
        )

    def test_same_batch_missing_guard_and_no_delivery_are_excluded(self):
        self.assertIsNone(
            measure(
                [response(1, "file_edit", "exec_command"), response(10)],
                [self.edit, command(2)],
                CHECKS,
            )
        )
        records = [response(1, "file_edit"), response(20, "exec_command"), response(40)]
        actions = [self.edit, command(2)]
        self.assertIsNone(
            measure(records, actions, [{**CHECKS[0], "pass_to_pass": ["another"]}])
        )
        records[-1]["delivered"] = False
        self.assertIsNone(measure(records, actions, CHECKS))

    def test_all_three_must_qualify_for_times(self):
        row = measure(
            [response(1, "file_edit"), response(11, "exec_command"), response(20)],
            [self.edit, command(2)],
            CHECKS,
        )
        complete = dict.fromkeys(CLIENTS, row)
        groups = {
            ("part", "task", 1): complete,
            ("part", "task", 2): {**complete, "pi": None},
        }
        result = summarize(groups)
        self.assertEqual(result["eligible"], {"orch": 2, "pi": 1, "opencode": 2})
        self.assertEqual(result["matched"], 1)
        self.assertEqual(result["matched_totals"]["orch"]["immediate_reply"], 1)
        del complete["pi"]
        with self.assertRaises(ValueError):
            summarize(groups)

    def test_reversed_phase_is_invalid(self):
        with self.assertRaises(ValueError):
            measure(
                [response(5, "file_edit"), response(6, "exec_command"), response(7)],
                [self.edit, command(2)],
                CHECKS,
            )
