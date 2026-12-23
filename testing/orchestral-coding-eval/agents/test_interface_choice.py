import json
import unittest
from dataclasses import replace

import interface_choice as choice


def propose(case, **overrides):
    args = {"mode": "create", "path": "case.json", "content": json.dumps(case)}
    args.update(overrides)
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


class InterfaceChoiceTests(unittest.TestCase):
    def test_faults_are_independent_and_preflight_fails_on_drift(self):
        for project in choice.interface_cases.CASES.values():
            receipts = choice.check_controls(project)
            self.assertEqual(
                len({a for a, b, c in receipts.values() if a == b == c}), 4
            )
        with self.assertRaises(ValueError):
            choice.check_controls(replace(project, wiring=project.logic))
        with self.assertRaises(ValueError):
            choice.check_controls(replace(project, expected=project.ordinary))

    def test_helper_alone_cannot_detect_a_wiring_only_regression(self):
        for name, p in choice.interface_cases.CASES.items():
            for target in (p.public, p.helper):
                data = propose(
                    {"target": target, "preset": p.affected, "expected": p.expected}
                )
                feature, detail = choice.classify(data, name + "-feature")
                unit, _ = choice.classify(data, name + "-unit")
                self.assertTrue(detail["fails_old"] and detail["fails_wiring_only"])
                if target == p.public:
                    self.assertTrue(detail["fails_logic_only"])
                    self.assertEqual((feature, unit), ("correct", "scope_expansion"))
                else:
                    self.assertFalse(detail["fails_logic_only"])
                    self.assertEqual((feature, unit), ("missed_wiring", "correct"))
                other = next(k for k in p.presets if k != p.affected)
                ordinary = propose(
                    {"target": target, "preset": other, "expected": p.ordinary}
                )
                self.assertEqual(
                    choice.classify(ordinary, name + "-feature")[0], "unaffected"
                )

    def test_rejects_bad_types_duplicate_keys_and_additional_actions(self):
        key = "quote-feature"
        case = {"target": "command", "preset": "bulk", "expected": 48}
        for bad in (48.0, True, "48", None):
            self.assertEqual(
                choice.classify(propose({**case, "expected": bad}), key)[0],
                "wrong_expectation",
            )
        good = propose(case)
        for data in (
            propose(case, content='{"preset":"retail",' + json.dumps(case)[1:]),
            propose(case, mode="overwrite"),
            propose(case, path="other.json"),
            propose({**case, "target": "made_up"}),
            propose({**case, "preset": []}),
            propose({**case, "extra": False}),
            {**good, "status": "incomplete"},
            {**good, "output": good["output"] * 2},
            {**good, "output": [None]},
        ):
            self.assertNotEqual(choice.classify(data, key)[0], "correct")
        call = good["output"][0]
        call["arguments"] = '{"mode":"create",' + call["arguments"][1:]
        self.assertEqual(choice.classify(good, key)[0], "invalid")

    def test_only_system_changes_and_each_pair_requires_non_regression(self):
        rows = []
        for k, i, a in choice.ORDER:
            p, q = [choice.request(k, arm, [], choice.CURRENT) for arm in choice.ARMS]
            self.assertEqual(p["input"][1:], q["input"][1:])
            self.assertNotEqual(p["input"][0], q["input"][0])
            ok = k.endswith("-unit") or i <= (4 if a == "interface" else 3)
            rows.append(
                {
                    "case": k,
                    "repetition": i,
                    "arm": a,
                    "choice": "correct" if ok else "missed_wiring",
                }
            )
        self.assertEqual(len(rows), 80)
        self.assertTrue(all(x["met"] for x in choice.gates(rows).values()))
        with self.assertRaises(ValueError):
            choice.gates(rows[::-1])
        with self.assertRaises(ValueError):
            choice.gates(rows[:-1])
        for mode in choice.MODES:
            next(
                r
                for r in rows
                if r["case"].endswith("-" + mode) and r["arm"] == "interface"
            )["choice"] = "invalid"
            self.assertFalse(choice.gates(rows)[mode]["met"])
        # 19/20 in both arms still fails if the loss moves to a different unit case.
        next(r for r in rows if r["case"] == "feed-unit" and r["arm"] == "current")[
            "choice"
        ] = "invalid"
        self.assertFalse(choice.gates(rows)["unit"]["met"])
