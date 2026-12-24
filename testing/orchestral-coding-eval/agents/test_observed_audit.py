import json
import unittest

import observed_audit as audit
from expectation_cases import CASES
from expectation_choice import classify


class ReviewTest(unittest.TestCase):
    def proposal(self, text):
        return {
            "id": "reply",
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "name": "file_write",
                    "arguments": json.dumps(
                        {"mode": "create", "path": "expected.json", "content": text}
                    ),
                }
            ],
        }

    def test_recover_each_original_position_and_contract(self):
        for i, (name, case) in enumerate(CASES.items()):
            values = list(case.expected)
            shift = i % 3
            p = self.proposal(json.dumps(values[shift:] + values[:shift]))
            for suffix in ("repair", "migration"):
                key = name + "-" + suffix
                result = audit.score(p, key)
                self.assertEqual(result, classify(p, key))
                self.assertEqual(
                    result[1],
                    {"defect": True, "adjacent": suffix == "repair", "ordinary": True},
                )

    def test_untrusted_values_and_cross_request_substitution(self):
        p = self.proposal('[{"a":0,"a":1},{},{}]')
        self.assertEqual(audit.score(p, "audit-repair"), ("invalid", None))
        p = self.proposal(json.dumps(CASES["audit"].expected))
        row = {
            "case": "audit-repair",
            "choice": "correct",
            "observed": dict.fromkeys(("defect", "adjacent", "ordinary"), True),
        }
        meter = {"status": "completed", "response_id": "reply", "calls": ["file_write"]}
        audit.verify_proposal(p, row, meter)
        with self.assertRaises(ValueError):
            audit.verify_proposal({**p, "id": "other"}, row, meter)
        with self.assertRaises(ValueError):
            audit.verify_proposal(self.proposal("[{},{},{}]"), row, meter)
        with self.assertRaises(ValueError):
            audit.verify_proposal(p, row, {**meter, "calls": []})

    def test_wins_and_losses_do_not_cancel_out(self):
        rows = [
            {
                "case": "x",
                "arm": arm,
                "repetition": rep,
                "choice": "correct" if i == rep else "mismatch",
            }
            for rep in range(2)
            for i, arm in enumerate(("source", "observed"))
        ]
        self.assertEqual(
            audit.pairs(rows)["x"], {"source": 1, "observed": 1, "wins": 1, "losses": 1}
        )
