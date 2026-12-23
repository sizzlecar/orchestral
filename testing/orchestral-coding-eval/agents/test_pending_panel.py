import unittest

from action_trace import Action
from pending_panel import ARMS, measure, summarize


class PendingPanel(unittest.TestCase):
    def observed(self, code=None, delivered=True, verified=True):
        obs = {
            "eligible_for_review": delivered and verified,
            "delivered": delivered,
            "verified": verified,
        }
        checks = [{"fail_to_pass": ["target"], "package": "demo"}]
        text = "test target ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"
        actions = [
            Action("file_edit", {}, 1, 1, {}, False),
            Action(
                "exec_command",
                {"cmd": "cargo test -p demo"},
                2,
                2,
                {"stdout": text, "alive": True, "session_id": 42},
                False,
            ),
        ]
        if code is not None:
            actions.append(
                Action(
                    "write_stdin",
                    {"session_id": 42},
                    3,
                    3,
                    {"stdout": "", "exit_code": code},
                    False,
                )
            )
        records = [{"reserved_usd": 0.01, "calls": [a.tool]} for a in actions]
        return measure(obs, checks, actions, records)

    def test_prior_named_pass_requires_successful_exit(self):
        pending = self.observed()
        self.assertEqual(pending["target_before_unknown_exit"], 1)
        self.assertFalse(pending["primary"])
        self.assertFalse(self.observed(101)["primary"])
        self.assertTrue(self.observed(0)["primary"])
        self.assertEqual(self.observed(0)["target_before_unknown_exit"], 0)

    def test_independent_check_and_delivery_are_both_required(self):
        for delivered, verified in ((True, False), (False, True)):
            row = self.observed(0, delivered, verified)
            self.assertTrue(row["target_after_edit"])
            self.assertFalse(row["primary"])

    def test_intervals_keep_each_task_together_and_show_degeneracy(self):
        rows = [
            {
                "task": t,
                "arm": a,
                "repetition": i,
                "metrics": {"primary": a == "orch" and t == "a"},
            }
            for t in ["a", "b"]
            for a in ARMS
            for i in range(1, 6)
        ]
        output = summarize(rows, ["a", "b"], draws=100)
        self.assertEqual(output["per_arm"], 10)
        delta = output["primary_differences"]["baseline"]
        self.assertEqual(delta["orch_minus_peer"], 0.5)
        self.assertEqual(delta["interval_95"], [0.0, 1.0])
        single = summarize(rows, ["b"], draws=100)
        self.assertTrue(single["primary_differences"]["pi"]["degenerate"])
        for bad in [rows[1:], rows[:-1] + [rows[0]]]:
            with self.assertRaises(ValueError):
                summarize(bad, ["a", "b"], draws=100)
