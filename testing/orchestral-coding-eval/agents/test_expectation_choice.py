import json
import unittest
from dataclasses import replace

import expectation_choice as probe


def proposal(key, change=False):
    case, _, order = probe.scenario(key)
    values = list(case.expected)
    if change:
        values[1] = case.changed
    args = {
        "mode": "create",
        "path": "expected.json",
        "content": json.dumps([values[i] for i in order]),
    }
    return {
        "status": "completed",
        "output": [
            {
                "type": "function_call",
                "name": "file_write",
                "arguments": json.dumps(args),
            }
        ],
    }


class ExpectedValueTests(unittest.TestCase):
    def test_scope_pairs_differ_only_in_adjacent_behavior(self):
        for key in {k for k, _, _ in probe.ORDER}:
            change = key.endswith("migration")
            self.assertEqual(probe.classify(proposal(key, change), key)[0], "correct")
            self.assertEqual(
                probe.classify(proposal(key, not change), key),
                ("mismatch", {"defect": True, "adjacent": False, "ordinary": True}),
            )
            a, b = [probe.request(key, arm, [], probe.CURRENT) for arm in probe.ARMS]
            self.assertEqual(a["input"][1:], b["input"][1:])
            self.assertNotEqual(a["input"][0], b["input"][0])

    def test_rejects_ambiguous_receipts_and_bool_as_integer(self):
        key = "pages-repair"
        output = proposal(key)
        call = output["output"][0]
        args = json.loads(call["arguments"])
        content = args["content"]
        for text in (content.replace("false", "0"), content.replace("3", "3.0")):
            call["arguments"] = json.dumps({**args, "content": text})
            self.assertEqual(probe.classify(output, key)[0], "mismatch")
        for text in (
            '{"mode":"replace",' + json.dumps(args)[1:],
            json.dumps({**args, "mode": "replace"}),
            json.dumps(
                {**args, "content": content.replace('"count":', '"count":2,"count":')}
            ),
        ):
            call["arguments"] = text
            self.assertEqual(probe.classify(output, key)[0], "invalid")
        self.assertEqual(
            probe.classify({**output, "output": [call, call]}, key)[0],
            "no_single_write",
        )

    def test_control_proof_requires_distinct_behavior_in_clean_directories(self):
        case = probe.expectation_cases.CASES["audit"]
        traces = probe.validate(case)
        self.assertEqual(len({a for a, b, c in traces if a == b == c}), 3)
        with self.assertRaises(ValueError):
            probe.validate(replace(case, changed=case.expected[1]))

    def test_gates_compare_pairs_and_require_both_scopes(self):
        rows = []
        for key, i, arm in probe.ORDER:
            ok = key.endswith("-migration") or i <= (4 if arm == "grounded" else 3)
            rows.append(
                {
                    "case": key,
                    "arm": arm,
                    "repetition": i,
                    "choice": "correct" if ok else "mismatch",
                }
            )
        self.assertTrue(all(group["met"] for group in probe.gates(rows).values()))
        with self.assertRaises(ValueError):
            probe.gates(rows[:-1])
        next(r for r in rows if r["arm"] == "current" and r["choice"] == "mismatch")[
            "choice"
        ] = "correct"
        self.assertFalse(probe.gates(rows)["repair"]["met"])
        next(
            r
            for r in rows
            if r["arm"] == "grounded" and r["case"].endswith("migration")
        )["choice"] = "mismatch"
        self.assertFalse(probe.gates(rows)["migration"]["met"])
