import json
import unittest
from pathlib import Path

import verification_sensitivity as v


class SensitivityTest(unittest.TestCase):
    def test_fault_detection_and_preserved_cases(self):
        path = v.HERE.parent / "reports/2026-12-26-verification-sensitivity.json"
        report = json.loads(path.read_text())
        self.assertEqual(report["catalog"], v.sha(v.CATALOG))
        self.assertEqual(report["driver"], v.sha(Path(v.__file__)))
        self.assertEqual(report["config"], v.sha(v.CARGO))
        self.assertEqual(report["probe"], v.sha(v.PROBE))
        self.assertEqual(report["base"], v.BASE)
        self.assertEqual(report["checks"], v.CHECKS)
        cases = report["results"]
        self.assertEqual(set(cases), {"reference", "empty", "aggregate", "zero", "both"})
        reference = cases["reference"]
        self.assertEqual(reference["single_document"], {v.CLI: "ok"})
        self.assertEqual(len(reference["discovery"]), 5)
        self.assertEqual(len(reference["contract"]), 3)
        expected = {
            "empty": "gitfile_boundary_excludes_parent_rules_and_empty_override_falls_back",
            "aggregate": "aggregate_instruction_bytes_are_bounded",
            "zero": "zero_instruction_budget_is_invalid",
        }
        for name, suites in cases.items():
            self.assertEqual(suites.keys(), v.CHECKS.keys())
            failures = set()
            for group, outcomes in suites.items():
                self.assertEqual(outcomes.keys(), reference[group].keys())
                self.assertLessEqual(set(outcomes.values()), {"ok", "FAILED"})
                failures.update(k for k, result in outcomes.items() if result == "FAILED")
            defects = ("aggregate", "zero") if name == "both" else (name,)
            self.assertEqual(failures, {expected[d] for d in defects if d in expected})
