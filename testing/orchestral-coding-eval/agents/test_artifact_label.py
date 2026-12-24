import json
import unittest

import artifact_label as trial
from artifact_label_check import gates


class LabelTest(unittest.TestCase):
    def setUp(self):
        self.case = trial.DUAL[0]
        self.ref = trial.page_choice.reference(self.case[0])
        self.args = {
            "artifact_ref": trial.locator(self.ref),
            "offset": 3000,
            "max_bytes": 500,
        }

    def proposal(self, arm="display", **changes):
        return trial.decide(
            {
                "status": "completed",
                "output": [
                    {
                        "type": "function_call",
                        "name": "artifact_read",
                        "arguments": json.dumps(self.args | changes),
                    }
                ],
            },
            self.case,
            arm,
        )

    def test_locator_is_scoped_to_arm_and_first_snapshot(self):
        self.assertEqual(
            self.proposal(), ("target", {"start": 3000, "size": 500, "display": True})
        )
        for arm in trial.ARMS:
            self.assertEqual(self.proposal(arm, artifact_ref=self.ref)[0], "target")
        self.assertEqual(self.proposal("full")[0], "wrong_reference")
        other = trial.page_choice.reference(self.case[0] + "-secondary")
        for ref in (self.ref[:-1], other, trial.locator(other)):
            self.assertEqual(self.proposal(artifact_ref=ref)[0], "wrong_reference")

    def test_interval_is_exact(self):
        for kw in ({"max_bytes": 501}, {"max_bytes": 499}, {"offset": 3001}):
            self.assertEqual(self.proposal(**kw)[0], "range")
        for kw in (
            {"find": "key"},
            {"offset": False},
            {"offset": -1},
            {"max_bytes": True},
            {"max_bytes": 0},
        ):
            self.assertEqual(self.proposal(**kw)[0], "invalid")

    def test_one_completed_call_required(self):
        action = {
            "type": "function_call",
            "name": "artifact_read",
            "arguments": json.dumps(self.args),
        }
        for state, actions in (
            ("completed", [action, action]),
            ("completed", []),
            ("incomplete", [action]),
        ):
            self.assertEqual(
                trial.decide(
                    {"status": state, "output": actions}, self.case, "display"
                ),
                ("other", None),
            )

    def test_only_visible_reference_differs(self):
        full, short = (trial.request(self.case, a, "system", []) for a in trial.ARMS)
        for item in short["input"]:
            if item.get("type") == "function_call_output":
                data = json.loads(item["output"])
                pair = data["result"]["artifact"]
                self.assertEqual(pair["artifact_ref"], trial.locator(pair["digest"]))
                item["output"] = item["output"].replace(
                    pair["artifact_ref"], pair["digest"]
                )
        self.assertEqual(full, short)

    def test_gates(self):
        rows = [
            {
                "arm": a,
                "case": c[0],
                "choice": "target",
                "selection": {"display": a == "display"},
                "usd": 8 if a == "display" else 10,
                "input": 10,
                "output": 1,
                "cached": 0,
            }
            for a in trial.ARMS
            for c in trial.CASES
            for _ in range(5)
        ]
        with self.assertRaises(ValueError):
            gates(rows[:-1])
        good = gates(rows)
        self.assertTrue(good["met"])
        self.assertEqual(good["interval"], [0.8, 0.8])
        rows[-1]["usd"] = 100
        self.assertFalse(gates(rows)["met"])
        rows[-1].update(usd=8, choice="other", selection=None)
        result = gates(rows)
        self.assertFalse(result["met"])
        for k in ("case_floor", "intervals", "valid"):
            self.assertFalse(result["guards"][k])
