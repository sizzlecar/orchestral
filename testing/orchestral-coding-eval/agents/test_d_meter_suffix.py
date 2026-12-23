import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from action_trace import Action
from d_meter_suffix import exposure
from selection_context import changes, context, production


class Continuation(unittest.TestCase):
    def test_reservations_remain_outstanding_and_never_count_as_settled(self):
        calls = [
            {
                "id": "x",
                "reserved_usd": 1,
                "estimated_usd": 0.3,
                "provider_request_id": "u",
                "response_id": "r",
            },
            {
                "id": "y",
                "reserved_usd": 0.8,
                "rejected": "ConnectionResetError",
                "delivered": False,
            },
            {
                "id": "z",
                "reserved_usd": 0.7,
                "rejected": "TimeoutError",
                "delivered": False,
            },
        ]
        events = [
            {"id": c["id"], "phase": "reserve", "usd": c["reserved_usd"]} for c in calls
        ]
        events.append({"id": "x", "phase": "settle", "usd": 0.3})
        gaps = {"y", "z"}
        result = exposure(calls, events, gaps, 3)
        self.assertEqual(result["settled_usd"], 0.3)
        self.assertEqual(result["reserved_unsettled_usd"], 1.5)
        self.assertIsNone(result["total_usd"])
        for altered, ledger, missing, limit in [
            (calls, events, gaps, 2),
            (calls, events, {"y"}, 3),
            (calls, events[:-1], gaps, 3),
            (calls, events + [{"id": "y", "phase": "settle", "usd": 0.1}], gaps, 3),
            (calls + [calls[0]], events, gaps, 3),
            (calls[:-1] + [dict(calls[-1], delivered=True)], events, gaps, 3),
            (calls[:-1] + [dict(calls[-1], response_id="r")], events, gaps, 3),
        ]:
            with self.assertRaises(ValueError):
                exposure(altered, ledger, missing, limit)

    def test_observation_requires_a_successful_prior_read_in_one_piece(self):
        edit = Action("apply_patch", {}, 5, 6, error=False)
        read = Action(
            "read", {}, 1, 3, result={"output": "1: first\n2: second"}, error=False
        )
        self.assertTrue(context([read, edit], "first\nsecond"))
        read.end = 5
        self.assertFalse(context([read, edit], "first"))
        read.end = 2
        read.error = True
        self.assertFalse(context([read, edit], "first"))
        read.error = False
        self.assertFalse(context([read, edit], "first\nthird"))
        with self.assertRaises(ValueError):
            context([read], "first")

    def test_line_diff_excludes_the_separate_test_module(self):
        old = production("fn classify() {\n bad\n}\n#[cfg(test)]\nmod tests {}")
        new = production("fn classify() {\n}\n#[cfg(test)]\nmod tests { ... }")
        self.assertEqual(changes(old, new), 1)
        self.assertEqual(changes(new, old), 1)
