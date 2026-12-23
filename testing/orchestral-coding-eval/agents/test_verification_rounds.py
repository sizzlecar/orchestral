import unittest

from action_trace import Action
from verification_rounds import audit

TEXT = "running 1 test\ntest check ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"


def step(*names):
    return {"reserved_usd": 0.01, "calls": list(names)}


def command(at, **overrides):
    out = {"exit_code": 0, "stdout": TEXT, "truncated": False, **overrides}
    return Action("exec_command", {"cmd": "cargo test -p demo"}, at, at, out, False)


class VerificationRounds(unittest.TestCase):
    def test_verification_cost_counts_next_request_once_not_every_test(self):
        actions = [self.edit, command(2), command(2)]
        rows = [step("file_edit"), step("exec_command", "exec_command"), step()]
        measurement = self.inspect(actions, rows)["verification_batch"]
        self.assertIsNone(measurement["next_uncached"])
        rows[-1]["usage"] = {
            "input_tokens": 1500,
            "input_tokens_details": {"cached_tokens": 700},
        }
        self.assertEqual(
            self.inspect(actions, rows)["verification_batch"],
            {
                "tool_results": 2,
                "test_commands": 2,
                "named_passes": [1, 1],
                "next_uncached": 800,
            },
        )
        rows[-1]["usage"]["input_tokens"] = 699
        with self.assertRaises(ValueError):
            self.inspect(actions, rows)

    def setUp(self):
        self.edit = Action("file_edit", {}, 1, 1, {}, False)

    def inspect(self, actions, records):
        return audit(actions, records, {"check"}, {"demo"})

    def test_separate_poll_carries_exit_across_requests(self):
        actions = [
            self.edit,
            Action(
                "exec_command",
                {"cmd": "cargo test -p demo"},
                2,
                2,
                {"alive": True, "session_id": 42, "stdout": ""},
                False,
            ),
            Action(
                "write_stdin",
                {"session_id": 42},
                3,
                3,
                {"exit_code": 0, "stdout": TEXT},
                False,
            ),
            Action("file_read", {}, 4, 4, {}, False),
        ]
        rows = [step(a.tool) for a in actions] + [{"rejected": "request cap"}]
        result = self.inspect(actions, rows)
        self.assertEqual(result["verification_batch"]["named_passes"], [1])
        self.assertEqual(result["verification_batch"]["tool_results"], 1)
        self.assertEqual(
            (result["target_at"], result["subsequent_tool_batches"]), (3, 1)
        )
        self.assertTrue(result["whole_package_first"])
        self.assertEqual(
            (result["requests"], result["denied"], result["poll_only"]), (4, 1, 1)
        )

    def test_same_batch_and_later_edit_disallow_credit(self):
        actions = [self.edit, command(2)]
        rows = [step("file_edit", "exec_command")]
        self.assertIsNone(self.inspect(actions, rows)["target_at"])
        actions.append(Action("file_edit", {}, 3, 3, {}, False))
        self.assertIsNone(
            self.inspect(actions, [step(a.tool) for a in actions])["target_at"]
        )

    def test_only_complete_named_successes_count(self):
        for overrides in (
            {"exit_code": 101},
            {"truncated": True},
            {"stdout": "running 0 tests\n"},
            {"stdout": TEXT.replace("check", "other")},
            {"dropped_bytes": 1},
        ):
            actions = [self.edit, command(2, **overrides)]
            result = self.inspect(actions, [step(a.tool) for a in actions])
            self.assertIsNone(result["target_at"])

    def test_cross_turn_overlap_fails_closed(self):
        self.edit.end = 3
        with self.assertRaises(ValueError):
            self.inspect(
                [self.edit, command(2)], [step("file_edit"), step("exec_command")]
            )
