import unittest

from blind_feature_review import eligible
from investigation_review import label


class ContinuityGate(unittest.TestCase):
    @staticmethod
    def success():
        turn = {
            "initial_history": True,
            "history": 3,
            "paid": 3,
            "violations": 0,
            "review": 0,
        }
        return {
            "within_limits_and_behavior": True,
            "prompts_on_first_request": [True, True],
            "turns": [turn.copy(), turn.copy()],
        }

    def test_requires_independent_behavior_and_both_turns(self):
        data = self.success()
        self.assertTrue(eligible(data))
        self.assertFalse(eligible(dict(data, within_limits_and_behavior=False)))
        self.assertFalse(eligible(dict(data, turns=data["turns"][:1])))
        self.assertFalse(eligible(dict(data, prompts_on_first_request=[True, False])))

    def test_missing_history_transient_changes_and_missing_usage_block_timing(self):
        for key, value in (
            ("history", 2),
            ("initial_history", False),
            ("violations", 1),
            ("review", 1),
            ("paid", 0),
        ):
            for index in (0, 1):
                with self.subTest(field=key, turn=index):
                    data = self.success()
                    data["turns"][index][key] = value
                    self.assertFalse(eligible(data))


class InvestigationReview(unittest.TestCase):
    def test_unreviewed_actions_and_missing_delivery_are_never_inspection(self):
        self.assertEqual(label([{"name": "file_read"}], False), "inspection")
        self.assertEqual(label([], True), "answer_ungraded")
        for actions in (
            [],
            [{"name": "file_edit"}],
            [{"name": "file_read"}, {"name": "file_write"}],
            [
                {
                    "name": "exec_command",
                    "arguments": '{"cmd":"git status --short && cargo build"}',
                }
            ],
        ):
            with self.assertRaises(ValueError):
                label(actions, False)


class CommandAccounting(unittest.TestCase):
    def test_long_session_poll_is_not_a_second_command(self):
        from action_trace import Action
        from blind_feature_review import process_totals

        def request(names, start, end):
            return {
                "reserved_usd": 1,
                "calls": names,
                "timing_ns": {"upstream": start * 1000000, "eof": end * 1000000},
            }

        actions = [
            Action(
                "exec_command",
                {"cmd": "private"},
                1,
                1,
                {"alive": True, "session_id": 44},
                False,
            ),
            Action(
                "write_stdin",
                {"session_id": 44},
                2,
                2,
                {"alive": False, "exit_code": 0},
                False,
            ),
        ]
        rows = [
            request(["exec_command"], 0, 5),
            request(["write_stdin"], 60005, 60013),
            request([], 60016, 60021),
        ]
        out = process_totals(actions, rows)
        self.assertEqual(out["commands"], 1)
        self.assertEqual(out["live_on_return"], 1)
        self.assertEqual(out["empty_polls"], 1)
        self.assertEqual(out["repeated_command_text"], 0)
        self.assertEqual(out["exit_unknown"], 0)
        self.assertNotIn("private", str(out))
        self.assertEqual(
            out["inter_request_gaps_ms"],
            {"launch_only": 60000, "poll_only": 3, "other": 0},
        )
        with self.assertRaises(ValueError):
            process_totals(actions[:-1], rows)
