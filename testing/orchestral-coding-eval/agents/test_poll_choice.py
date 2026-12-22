import json
import unittest
from collections import Counter

from poll_choice import CASES, HINTS, classify, request, schedule


class PollChoiceTests(unittest.TestCase):
    def test_only_last_hint_changes_and_order_is_balanced(self):
        self.assertEqual(len(set(map(tuple, schedule()))), 40)
        self.assertEqual(
            Counter(t[-1] for t in schedule()[::2]), {k: 10 for k in HINTS}
        )
        for case in CASES:
            old, new = [request(case, k, []) for k in HINTS]
            before, after = [
                json.loads(r["input"][-1].pop("output")) for r in (old, new)
            ]
            self.assertNotEqual(before.pop("next"), after.pop("next"))
            self.assertEqual(before, after)
            self.assertEqual(old, new)

    def test_does_not_count_a_restart_or_input_as_waiting(self):
        def decision(name="write_stdin", **kw):
            call = {
                "type": "function_call",
                "name": name,
                "arguments": json.dumps({"session_id": 3, **kw}),
            }
            return classify({"status": "completed", "output": [call]})[0]

        self.assertEqual(decision(), "long")
        self.assertEqual(decision(yield_time_ms=30000), "long")
        self.assertEqual(decision(yield_time_ms=1000), "short")
        self.assertEqual(decision(wait_mode="output"), "other")
        self.assertEqual(decision(chars="y"), "other")
        self.assertEqual(decision(session_id=4), "other")
        self.assertEqual(decision(name="exec_command"), "other")
        self.assertEqual(decision(yield_time_ms=True), "other")
