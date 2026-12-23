import unittest

from action_trace import Action
from last_step_panel import EXHAUSTED, metrics, silent_limits


class SilentLimits(unittest.TestCase):
    def setUp(self):
        self.action = {
            "reserved_usd": 0.01,
            "status": "completed",
            "calls": ["inspect"],
        }
        self.stop = {
            "reserved_usd": 0.01,
            "status": "incomplete",
            "calls": [],
            "usage": {
                "output_tokens": 128,
                "output_tokens_details": {"reasoning_tokens": 128},
            },
        }

    def test_requires_prior_action_and_no_text_or_proposal(self):
        mixed = dict(self.stop, usage=dict(self.stop["usage"], output_tokens=129))
        partial = dict(self.stop, calls=["edit"])
        rows = [self.stop, self.action, mixed, partial, self.stop, self.action]
        result = silent_limits(rows, 128)
        (event,) = result["events"]
        self.assertEqual((event["request"], event["next_proposals"]), (5, ["inspect"]))
        self.assertTrue(event["at_output_cap"])
        self.assertEqual(result["unknown_breakdown"], 0)

    def test_denial_does_not_count_as_a_new_decision(self):
        denial = {"rejected": "request cap"}
        result = silent_limits([self.action, self.stop, denial], 200)
        (event,) = result["events"]
        self.assertFalse(event["at_output_cap"])
        self.assertIsNone(event["next_proposals"])

    def test_unknown_usage_cannot_be_credited(self):
        self.stop["usage"]["output_tokens_details"] = None
        result = silent_limits([self.action, self.stop], 128)
        self.assertEqual(result, {"events": [], "unknown_breakdown": 1})
        self.stop["usage"]["output_tokens_details"] = {"reasoning_tokens": 129}
        with self.assertRaises(ValueError):
            silent_limits([self.action, self.stop], 128)


class LastStepPanel(unittest.TestCase):
    def setUp(self):
        self.obs = {
            "arm": "baseline",
            "delivered": False,
            "eligible_for_review": False,
            "verified": True,
            "request_cap_denial": False,
        }
        self.process = {"exit_code": 1, "timed_out": False, "output_limit": False}
        self.records = [
            {
                "reserved_usd": 0.01,
                "status": "completed",
                "calls": [k],
                "delivered": False,
            }
            for k in ("file_edit", "file_read")
        ]
        self.actions = [Action("file_edit", {}, 1, 1, {}, False)]

    def score(self, errors=(EXHAUSTED,), empty=True):
        return metrics(
            self.obs,
            [{"fail_to_pass": ["check"], "package": "pkg"}],
            self.actions,
            self.records,
            2,
            self.process,
            errors,
            empty,
        )

    def test_uncommitted_last_proposal_is_charged_and_unverified(self):
        result = self.score()
        self.assertTrue(result["verified_without_delivery"])
        self.assertTrue(result["model_steps_exhausted"])
        self.assertEqual(result["requests"], 2)
        self.assertFalse(result["primary"])
        self.assertEqual(result["unexecuted_last_proposals"], 1)
        self.assertFalse(result["target_after_edit"])

    def test_do_not_drop_an_executed_or_unexplained_proposal(self):
        with self.assertRaises(ValueError):
            self.score(errors=())
        with self.assertRaises(ValueError):
            self.score(empty=False)
        self.actions.append(Action("file_read", {}, 2, 2, {}, False))
        with self.assertRaises(ValueError):
            self.score()

    def test_outer_denial_preserves_last_execution_and_is_separate(self):
        self.actions.append(Action("file_read", {}, 2, 2, {}, False))
        self.records.append({"rejected": "request cap"})
        self.obs.update(request_cap_denial=True)
        result = self.score(errors=())
        self.assertTrue(result["rejected_by_meter"])
        self.assertFalse(result["model_steps_exhausted"])
        self.assertEqual(result["unexecuted_last_proposals"], 0)
        with self.assertRaises(ValueError):
            self.score()

    def test_mechanical_success_and_direct_verification_remain_distinct(self):
        self.obs.update(eligible_for_review=True, delivered=True)
        self.records[-1].update(delivered=True, calls=[])
        self.process.update(exit_code=0)
        result = self.score(errors=(), empty=False)
        self.assertTrue(result["primary"])
        self.assertFalse(result["eligible_with_target"])
        self.assertFalse(result["tools_at_ceiling"])
