import json
import unittest

import observed_contract as study


class ObservationTest(unittest.TestCase):
    def test_pre_change_values_are_not_repair_or_migration_answers(self):
        for name, case in study.CASES.items():
            values = study.observe(name, study.original.validate(case))
            for mode in ("repair", "migration"):
                key = name + "-" + mode
                a, b = [
                    study.inputs(key, arm, [], "Inspect before editing.", values)
                    for arm in study.ARMS
                ]
                self.assertEqual(a["input"][:2], b["input"][:2])
                old, new = [
                    json.loads(p["input"][-1]["output"])["stdout"] for p in (a, b)
                ]
                self.assertEqual(new, old + values)
                data = {
                    "status": "completed",
                    "output": [
                        {
                            "type": "function_call",
                            "name": "file_write",
                            "arguments": json.dumps(
                                {
                                    "path": "expected.json",
                                    "mode": "create",
                                    "content": values,
                                }
                            ),
                        }
                    ],
                }
                label, flags = study.original.classify(data, key)
                self.assertEqual(label, "mismatch")
                self.assertFalse(flags["defect"])
                self.assertEqual(flags["adjacent"], mode == "repair")
                self.assertTrue(flags["ordinary"])

    def test_gates_do_not_reward_copying_the_old_result(self):
        rows = [
            {
                "case": case,
                "repetition": rep,
                "arm": arm,
                "choice": "correct" if arm == "observed" or rep > 1 else "mismatch",
            }
            for case, rep, arm in study.ORDER
        ]
        self.assertTrue(all(v["met"] for v in study.gates(rows).values()))
        for r in rows:
            if (
                r["arm"] == "observed"
                and r["case"].endswith("migration")
                and r["repetition"] == 1
            ):
                r["choice"] = "mismatch"
        self.assertFalse(study.gates(rows)["migration"]["met"])
        with self.assertRaises(ValueError):
            study.gates(rows[1:])
